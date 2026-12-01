"""No Docker or source calls: exercise the maintenance protocol and its users."""
from argparse import Namespace
from contextlib import contextmanager, nullcontext
import io
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from queue import Empty
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import maintenance_lr1 as maintenance
import audit_lr1
import bootstrap_lr1
import health_lr1


def compete(root, queue):
    # systemd jobs do not inherit the controlling process's open descriptor.
    os.environ.pop(maintenance.LOCK_FD_ENV, None)
    try:
        with maintenance.MaintenanceLock(root):
            queue.put("entered")
    except BlockingIOError:
        queue.put("blocked")


def delayed_bootstrap(root, queue):
    os.environ.pop(maintenance.LOCK_FD_ENV, None)

    def command(root, *args, **kwargs):
        queue.put("mutation")
        return ""

    with patch.object(bootstrap_lr1, "command", side_effect=command), \
            patch.object(bootstrap_lr1, "run_command", return_value=subprocess.CompletedProcess([], 1, stdout="")), \
            patch.object(bootstrap_lr1, "update_env"), patch.object(bootstrap_lr1, "assert_no_backfill"):
        queue.put("started")
        bootstrap_lr1.prepare_backfill(Path(root), {"history_from": "2026-10-12", "history_to": "2026-10-19"})
        queue.put("done")


@unittest.skipUnless(os.name == "posix", "Linux flock integration; mocks below also run on Windows")
class FlockTests(unittest.TestCase):
    def test_shell_child_retains_and_validates_parent_lock_descriptor(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            jobs = root / "jobs"
            jobs.mkdir()
            script = jobs / "maintenance_lr1.py"
            shutil.copyfile(maintenance.__file__, script)
            with maintenance.MaintenanceLock(root):
                child = maintenance.run_command(
                    ["/bin/sh", "-c", 'exec "$1" "$2" --check-inherited',
                     "validate-lock", sys.executable, str(script)], root=root,
                    capture_output=True, text=True)
                self.assertEqual(child.returncode, 0, child.stderr)
                with self.assertRaises(BlockingIOError):
                    with maintenance.FileLock(root / "data/raw/state/maintenance.lock"):
                        pass

    def test_delayed_bootstrap_cannot_mutate_during_snapshot(self):
        with tempfile.TemporaryDirectory() as folder:
            ctx = multiprocessing.get_context("spawn")
            queue = ctx.Queue()
            with maintenance.MaintenanceLock(folder):
                child = ctx.Process(target=delayed_bootstrap, args=(folder, queue))
                child.start()
                self.assertEqual(queue.get(timeout=10), "started")
                with self.assertRaises(Empty):
                    queue.get(timeout=.2)
            messages = []
            while not messages or messages[-1] != "done":
                messages.append(queue.get(timeout=10))
            self.assertIn("mutation", messages)
            child.join(10)
            self.assertEqual(child.exitcode, 0)
            queue.close()

    def test_root_uses_repository_owner_instead_of_fixed_uid(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            owner = root.stat()
            with patch.object(os, "geteuid", return_value=0), patch.object(os, "chown") as chown:
                with maintenance.MaintenanceLock(root):
                    chown.assert_called_once_with(root / "data/raw/state/maintenance.lock", owner.st_uid, owner.st_gid)

    def test_competing_job_is_blocked_until_owner_finishes(self):
        with tempfile.TemporaryDirectory() as folder:
            ctx = multiprocessing.get_context("spawn")
            queue = ctx.Queue()
            with maintenance.MaintenanceLock(folder):
                child = ctx.Process(target=compete, args=(folder, queue))
                child.start()
                self.assertEqual(queue.get(timeout=10), "blocked")
                child.join(10)
                self.assertEqual(child.exitcode, 0)
            child = ctx.Process(target=compete, args=(folder, queue))
            child.start()
            self.assertEqual(queue.get(timeout=10), "entered")
            child.join(10)
            self.assertEqual(child.exitcode, 0)
            queue.close()

    def test_sync_child_borrows_lock_but_parent_still_owns_it(self):
        with tempfile.TemporaryDirectory() as folder:
            with maintenance.MaintenanceLock(folder):
                code = ("import sys;from maintenance_lr1 import MaintenanceLock;"
                        "exec('with MaintenanceLock(sys.argv[1]):\\n print(\"borrowed\")')")
                env = dict(os.environ, PYTHONPATH=str(Path(maintenance.__file__).parent))
                child = maintenance.run_command([sys.executable, "-c", code, folder], root=folder,
                                                env=env, capture_output=True, text=True, check=True)
                self.assertEqual(child.stdout.strip(), "borrowed")
                with self.assertRaises(BlockingIOError):
                    with maintenance.FileLock(Path(folder) / "data/raw/state/maintenance.lock"):
                        pass

    def test_health_keeps_lock_during_docker_decisions(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            evidence = root / "data/evidence"
            evidence.mkdir(parents=True)
            real_read = Path.read_text

            def read(path, *args, **kwargs):
                if str(path) == "/proc/sys/kernel/random/boot_id":
                    return "test-boot"
                if str(path) == "/proc/1/stat":
                    return "1 (init) " + " ".join(["0"] * 20)
                return real_read(path, *args, **kwargs)

            def service(*args):
                # A backup starting after the original probe must still block.
                with self.assertRaises(BlockingIOError):
                    with maintenance.FileLock(root / "data/raw/state/maintenance.lock"):
                        pass
                return "active"

            with patch.object(health_lr1, "ROOT", root), patch.object(health_lr1, "EVIDENCE", evidence), \
                    patch.object(Path, "read_text", new=read), patch.object(health_lr1, "service", side_effect=service), \
                    patch.object(health_lr1, "run", return_value=""), patch("sys.stdout", new=io.StringIO()):
                health_lr1.health_once(Namespace(pressure="normal"))


class MaintenanceUserTests(unittest.TestCase):
    def test_backfill_resume_reuses_owned_container_without_new_connection(self):
        calls = []

        def command(root, *args, **kwargs):
            calls.append(args)
            if "{{json .Config.Labels}}" in args:
                return json.dumps({"com.docker.compose.project": "bigdata-stand",
                                   "com.docker.compose.service": "collector"})
            if "{{json .Config.Cmd}}" in args:
                return '["backfill"]'
            return ""

        with patch.object(bootstrap_lr1, "MaintenanceLock", return_value=nullcontext()), \
                patch.object(bootstrap_lr1, "run_command", return_value=subprocess.CompletedProcess(
                    [], 0, stdout=json.dumps({"Running": True, "ExitCode": 0}))), \
                patch.object(bootstrap_lr1, "command", side_effect=command):
            bootstrap_lr1.prepare_backfill(Path("stand"), {})
        self.assertFalse(any(c[:3] == ("docker", "compose", "run") for c in calls))
        self.assertFalse(any(c[:2] == ("docker", "rm") for c in calls))

    def test_backfill_name_collision_leaves_other_task_and_record_untouched(self):
        calls = []

        def command(root, *args, **kwargs):
            calls.append(args)
            return '{}' if "{{json .Config.Labels}}" in args else '["other-task"]'

        with patch.object(bootstrap_lr1, "MaintenanceLock", return_value=nullcontext()), \
                patch.object(bootstrap_lr1, "run_command", return_value=subprocess.CompletedProcess(
                    [], 0, stdout=json.dumps({"Running": True, "ExitCode": 0}))), \
                patch.object(bootstrap_lr1, "command", side_effect=command):
            with self.assertRaisesRegex(RuntimeError, "another task"):
                bootstrap_lr1.prepare_backfill(Path("stand"), {})
        self.assertTrue(all(c[:2] == ("docker", "inspect") for c in calls))

    def test_invalid_inherited_flag_cannot_skip_lock(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {maintenance.LOCK_FD_ENV: "-1"}):
            with self.assertRaises(ValueError):
                maintenance.inherited_fd(folder)

    def test_stop_audit_failure_restores_only_previously_running_record(self):
        for running in (False, True):
            calls = []

            def docker(root, *args):
                calls.append(args)
                return "container-id" if args[:4] == ("compose", "ps", "--status", "running") and running else ""

            @contextmanager
            def source(*args, **kwargs):
                calls.append(("source-enter",))
                try:
                    yield
                finally:
                    calls.append(("source-exit",))

            with patch.object(maintenance, "inherited_fd", return_value=3), \
                    patch.object(maintenance, "assert_no_backfill"), \
                    patch.object(maintenance, "docker_command", side_effect=docker), \
                    patch.object(maintenance, "FileLock", side_effect=source):
                with self.assertRaisesRegex(RuntimeError, "audit failed"):
                    with maintenance.stopped_collector(Path("stand")):
                        raise RuntimeError("audit failed")
            self.assertEqual(any(c[:2] == ("compose", "stop") for c in calls), running)
            self.assertEqual(any(c[:4] == ("compose", "--profile", "lab1", "up") for c in calls), running)
            if running:
                self.assertLess(calls.index(("source-exit",)), len(calls)-1)

    def test_backfill_refused_before_record_is_stopped(self):
        with patch.object(maintenance, "inherited_fd", return_value=3), \
                patch.object(maintenance, "assert_no_backfill", side_effect=RuntimeError("backfill running")), \
                patch.object(maintenance, "docker_command") as command:
            with self.assertRaises(RuntimeError):
                with maintenance.stopped_collector(Path("stand")):
                    pass
            command.assert_not_called()

    def test_delayed_bootstrap_gets_own_lock_and_waits_without_it(self):
        held, calls = [], []

        @contextmanager
        def lock(*args, **kwargs):
            self.assertFalse(held)
            held.append(True)
            try:
                yield
            finally:
                held.pop()

        def command(root, *args, **kwargs):
            calls.append(args)
            if args[:2] == ("docker", "wait"):
                self.assertFalse(held, "health must be able to pause the backfill")
                return "0"
            self.assertTrue(held, "every state mutation needs the child's own lock")
            return ""

        def inspect(*args, **kwargs):
            self.assertTrue(held)
            return subprocess.CompletedProcess(args, 1, stdout="")

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(bootstrap_lr1, "MaintenanceLock", side_effect=lock), \
                    patch.object(bootstrap_lr1, "command", side_effect=command), \
                    patch.object(bootstrap_lr1, "run_command", side_effect=inspect), \
                    patch.object(bootstrap_lr1, "update_env"), patch.object(bootstrap_lr1, "assert_no_backfill"), \
                    patch("sys.stdout", new=io.StringIO()):
                bootstrap_lr1.bootstrap(root)
            self.assertTrue(any(c[:3] == ("docker", "compose", "run") for c in calls))
            plan = json.loads((root / "data/raw/state/lr1-plan.json").read_text(encoding="utf-8"))
            self.assertEqual(plan["status"], "record_started")

    def test_audit_output_preserves_frozen_and_existing_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with self.assertRaises(ValueError):
                audit_lr1.evidence_output(root, "reports/lr1/measurement-24h.json")
            path = root / "already.json"
            path.write_text("{}")
            with self.assertRaises(FileExistsError):
                audit_lr1.evidence_output(root, path)
            self.assertTrue(audit_lr1.evidence_output(root).is_relative_to(root / "data/evidence"))


if __name__ == "__main__":
    unittest.main()
