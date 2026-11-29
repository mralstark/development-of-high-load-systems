"""One lock for lab state changes; children may borrow only a validated lock FD.

Lock order is maintenance -> source. Never wait for a child that needs a new
maintenance lock while holding this one. Detached jobs acquire it themselves.
"""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess

LOCK_FD_ENV = "LR1_MAINTENANCE_FD"


def _flock(fd, *, blocking=False, unlock=False):
    import fcntl
    operation = fcntl.LOCK_UN if unlock else fcntl.LOCK_EX
    if not blocking and not unlock:
        operation |= fcntl.LOCK_NB
    fcntl.flock(fd, operation)


def inherited_fd(root):
    """An environment flag alone is not ownership: verify the inherited file."""
    encoded = os.environ.get(LOCK_FD_ENV)
    if encoded is None:
        return None
    try:
        fd = int(encoded)
        actual = os.fstat(fd)
        expected = (Path(root) / "data/raw/state/maintenance.lock").stat()
        if fd < 3 or (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino):
            raise ValueError("wrong lock file")
        _flock(fd)
        return fd
    except (OSError, ValueError) as exc:
        raise ValueError("invalid inherited maintenance lock descriptor") from exc


class FileLock:
    def __init__(self, path, *, blocking=False):
        self.path, self.blocking, self.file = Path(path), blocking, None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open("a+")
        try:
            _flock(self.file.fileno(), blocking=self.blocking)
        except BaseException:
            self.file.close()
            raise
        return self

    def __exit__(self, *_):
        self.file.close()  # Close releases this process's lock, including errors.


class MaintenanceLock:
    def __init__(self, root, *, blocking=False):
        self.root, self.blocking = Path(root), blocking
        self.lock = None
        self.previous = None

    def __enter__(self):
        self.previous = os.environ.get(LOCK_FD_ENV)
        self.fd = inherited_fd(self.root)
        if self.fd is None:
            path = self.root / "data/raw/state/maintenance.lock"
            self.lock = FileLock(path, blocking=self.blocking)
            self.lock.__enter__()
            self.fd = self.lock.file.fileno()
            # root health and student jobs share the repository owner's lock.
            if hasattr(os, "geteuid") and os.geteuid() == 0:
                owner = self.root.stat()
                os.chown(path, owner.st_uid, owner.st_gid)
                path.chmod(0o660)
        os.environ[LOCK_FD_ENV] = str(self.fd)
        return self

    def __exit__(self, *_):
        if self.previous is None:
            os.environ.pop(LOCK_FD_ENV, None)
        else:
            os.environ[LOCK_FD_ENV] = self.previous
        if self.lock is not None:
            self.lock.__exit__()


def run_command(args, *, root, **kwargs):
    """Preserve ownership only for an explicitly spawned, synchronous child."""
    fd = inherited_fd(root)
    if fd is not None:
        kwargs["pass_fds"] = (fd,)
    return subprocess.run(args, **kwargs)


def docker_command(root, *args):
    return run_command(("docker", *args), root=root, cwd=root, check=True,
                       capture_output=True, text=True).stdout.strip()


def assert_no_backfill(root):
    """Check before stopping record; maintenance excludes new bootstrap starts."""
    ids = docker_command(root, "ps", "-q", "--filter", "label=com.docker.compose.project=bigdata-stand",
                         "--filter", "label=com.docker.compose.service=collector").splitlines()
    for identity in ids:
        command = json.loads(docker_command(root, "inspect", "--format", "{{json .Config.Cmd}}", identity))
        if command and command[0] == "backfill":
            raise RuntimeError("backfill is running; wait or pause it before maintenance")


@contextmanager
def stopped_collector(root):
    """Under maintenance: stop record, lock raw, restore only if it was running."""
    if inherited_fd(root) is None:
        raise RuntimeError("stopped_collector requires maintenance ownership")
    assert_no_backfill(root)
    running = bool(docker_command(root, "compose", "ps", "--status", "running", "-q", "collector"))
    if running:
        docker_command(root, "compose", "stop", "--timeout", "30", "collector")
    try:
        with FileLock(Path(root) / "data/raw/state/source.lock"):
            yield
    finally:
        # Release source.lock before restart, otherwise the new collector fails.
        if running:
            docker_command(root, "compose", "--profile", "lab1", "up", "-d", "collector")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-inherited", action="store_true")
    parser.add_argument("--require-no-backfill", action="store_true")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[1]
    if args.check_inherited:
        if inherited_fd(root) is None:
            parser.error("no inherited maintenance lock")
        return 0
    if args.require_no_backfill:
        if inherited_fd(root) is None:
            parser.error("no inherited maintenance lock")
        assert_no_backfill(root)
        return 0
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("provide a command after --")
    with MaintenanceLock(root, blocking=True):
        return run_command(command, root=root).returncode


if __name__ == "__main__":
    raise SystemExit(main())
