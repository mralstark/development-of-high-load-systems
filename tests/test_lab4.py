"""LR4 guardrails without Docker, catalog, S3, or invented benchmark results."""
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from urllib.request import Request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from lab4_run import Runner, json_results, planned_periods, profile_stats, safe_diagnostics
from lab4_maintenance import Exercise, partition_day, partition_files, sql_sections
from lab4_input import ReleaseRedirect, download_asset, manifest_values, restore


class LoadingTests(unittest.TestCase):
    def test_history_daily_last_day_exactly_24_hour_periods(self):
        periods = planned_periods(["2026-10-17", "2026-10-18", "2026-10-19"])
        self.assertEqual(len(periods), 26)
        self.assertEqual([p[2] for p in periods[:2]], ["day", "day"])
        self.assertEqual([p[0].hour for p in periods[2:]], list(range(24)))
        self.assertTrue(all(b[0] == a[1] for a,b in zip(periods, periods[1:])))
        self.assertEqual(periods[-1][1].date(), date(2026, 10, 20))

    def test_missing_day_is_not_silently_bridged(self):
        with self.assertRaises(ValueError):
            planned_periods(["2026-10-17", "2026-10-19"])

    def test_cli_multiple_json_results_select_last_result(self):
        self.assertEqual(json_results('[{"valid":true}]\n[{"period_rows":42}]'), [{"period_rows":42}])

    def test_missing_http_metric_is_not_replaced_by_object_size(self):
        with self.assertRaises(ValueError):
            profile_stats("Total Files Read: 24\nlogical parquet bytes: 900000")

    def test_sql_diagnostics_keep_error_but_remove_init_credentials(self):
        private = "CREATE SECRET s3sec (KEY_ID 'PRIVATE-ID', SECRET 'PRIVATE''KEY');\nCREATE SECRET ic(TOKEN 'PRIVATE-TOKEN');"
        diagnostic = "Binder Error: unknown column\nCREATE SECRET s3sec (KEY_ID 'PRIVATE-ID', SECRET 'PRIVATE''KEY');\nPRIVATE'KEY\nPRIVATE-TOKEN"
        safe = safe_diagnostics(diagnostic, private)
        self.assertIn("Binder Error: unknown column", safe)
        for secret in ("PRIVATE-ID", "PRIVATE'KEY", "PRIVATE''KEY", "PRIVATE-TOKEN"):
            self.assertNotIn(secret, safe)

    def test_http_stat_keeps_the_display_rounding(self):
        plan = "HTTPFS HTTP Stats\n in: 1.25 MiB\n out: 0 bytes\nTotal Files Read: 24"
        actual = profile_stats(plan)
        self.assertEqual(actual["files_read"], 24)
        self.assertEqual(actual["http_in_bytes_from_display"], 1.25*1024**2)
        self.assertIn("rounded", actual["byte_precision"])

    def test_repeat_last_hour_preserves_three_counts_and_requires_new_snapshot(self):
        with tempfile.TemporaryDirectory() as temporary:
            runner = Runner(Path(temporary)/"proof")
            before = dict(rows=200, unique_keys=200, hour_rows=10, snapshot_id=111, snapshot_count=31)
            after = dict(before, snapshot_id=112, snapshot_count=32)
            runner.duck = Mock(side_effect=[[before], [{"period_rows":10}], [after]])
            result = runner.repeat_hour(dict(start="2026-10-19T23:00:00+00:00", end="2026-10-20T00:00:00+00:00",
                                             clean_source="s3://lake/clean/events/event_date=2026-10-19/*.parquet"), "DELETE; INSERT;")
            self.assertTrue(result["idempotent"])
            self.assertTrue((runner.evidence/"repeat.json").exists())
            self.assertEqual([call.args[1] for call in runner.duck.call_args_list],
                             ["repeat-before", "repeat-load", "repeat-after"])

    def test_pruning_accepts_actual_cli_text_explain_in_json_mode(self):
        with tempfile.TemporaryDirectory() as temporary:
            runner = Runner(Path(temporary)/"proof")
            runner.duck = Mock(side_effect=[
                "HTTPFS HTTP Stats\n in: 24.2 MiB\nTotal Files Read: 32",
                "HTTPFS HTTP Stats\n in: 3.0 MiB\nTotal Files Read: 1"])
            result = runner.pruning("2026-10-18")
            self.assertTrue(result["pruning_confirmed"])
            self.assertEqual(result["all-days"]["files_read"], 32)
            self.assertEqual(result["one-day"]["files_read"], 1)

    def test_repeat_duplicate_count_is_saved_as_failure_not_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            runner = Runner(Path(temporary)/"proof")
            before = dict(rows=200, unique_keys=200, hour_rows=10, snapshot_id=111, snapshot_count=31)
            after = dict(before, rows=210, hour_rows=20, snapshot_id=112, snapshot_count=32)
            runner.duck = Mock(side_effect=[[before], [{"period_rows":20}], [after]])
            with self.assertRaisesRegex(ValueError, "preserve counts"):
                runner.repeat_hour(dict(start="2026-10-19T23:00:00+00:00", end="2026-10-20T00:00:00+00:00",
                                        clean_source="s3://lake/clean/events/event_date=2026-10-19/*.parquet"), "DELETE; INSERT;")
            self.assertFalse(json.loads((runner.evidence/"repeat.json").read_text())["idempotent"])


class MaintenanceTests(unittest.TestCase):
    def test_spark_sql_api_receives_call_without_script_semicolon(self):
        exercise = Exercise.__new__(Exercise)
        exercise.spark = Mock()
        exercise.spark.sql.return_value.collect.return_value = []
        exercise.params = {}
        exercise.sections = {"rollback":"CALL lake.system.rollback_to_snapshot('clean.events', ${before_snapshot});\n"}
        exercise.save = Mock()
        exercise.sql("rollback", before_snapshot=111)
        exercise.spark.sql.assert_called_once_with("CALL lake.system.rollback_to_snapshot('clean.events', 111)")

    def test_partition_mapping_accepts_date_and_epoch_day(self):
        self.assertEqual(partition_day({"event_time_day": date(1970,1,2)}), "1970-01-02")
        self.assertEqual(partition_day({"event_time_day": 1}), "1970-01-02")
        with self.assertRaises(ValueError):
            partition_day({"year": 2026, "month": 10})

    def test_partition_file_identity_uses_paths_not_just_counts(self):
        rows = [dict(partition={"day": date(2026,10,19)}, file_path="s3://lake/a.parquet"),
                dict(partition={"day": date(2026,10,19)}, file_path="s3://lake/b.parquet")]
        self.assertEqual(len(partition_files(rows)["2026-10-19"]), 2)

    def test_snapshot_query_failure_still_rolls_back_bad_append(self):
        exercise = Exercise.__new__(Exercise)
        exercise.current_snapshot = Mock(return_value=111)
        calls = []

        def sql(name, **values):
            calls.append((name, values))
            if name in ("count", "period_count"):
                return [{"n": 42}]
            if name == "previous_snapshot":
                raise RuntimeError("time travel unavailable")
            return []

        exercise.sql = sql
        with self.assertRaisesRegex(RuntimeError, "time travel unavailable"):
            exercise.error_and_rollback()
        self.assertIn(("bad_append", {}), calls)
        self.assertEqual(calls[-1], ("rollback", {"before_snapshot":111}))

    def test_fragmented_history_rejected_before_default_compaction(self):
        exercise = Exercise.__new__(Exercise)
        exercise.day = date(2026,10,19)
        rows = [dict(partition={"day": date(2026,10,18)}, file_path=f"old-{i}") for i in range(2)]
        rows += [dict(partition={"day": exercise.day}, file_path=f"last-{i}") for i in range(24)]
        exercise.sql = Mock(return_value=rows)
        with self.assertRaisesRegex(ValueError, "exactly one"):
            exercise.compact()
        exercise.sql.assert_called_once_with("files")

    def test_maintenance_sql_uses_actual_snapshot_parameters_and_default_compaction(self):
        sections = sql_sections((Path(__file__).resolve().parents[1] / "jobs/maintenance.sql").read_text(encoding="utf-8"))
        self.assertIn("VERSION AS OF ${before_snapshot}", sections["previous_snapshot"])
        self.assertNotIn("options", sections["compact"].lower())
        self.assertIn("retain_last => 1", sections["expire"])
        self.assertIn("ADD COLUMN bot BOOLEAN", sections["evolve"])


class SavedCleanInputTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.days = [f"2026-10-{day:02}" for day in range(12,20)]
        self.payload = b"PAR1saved-clean-fixturePAR1"

    def archive(self, extra=None, omit=None):
        path = self.root / "input.tar.gz"
        with tarfile.open(path, "w:gz") as output:
            for day in self.days:
                if day == omit:
                    continue
                member = tarfile.TarInfo(f"clean/events/event_date={day}/events.parquet")
                member.size = len(self.payload)
                output.addfile(member, io.BytesIO(self.payload))
            if extra is not None:
                output.addfile(extra, io.BytesIO(b"x"*extra.size) if extra.isfile() else None)
        manifest = dict(asset_id=123, sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                        days=self.days, query_day="2026-10-18", last_day="2026-10-19")
        return path, manifest

    def test_eight_original_files_restored_byte_for_byte(self):
        archive, manifest = self.archive()
        restored = self.root / "restored"
        objects = restore(archive, manifest, restored)
        self.assertEqual(len(objects), 8)
        for item in objects:
            self.assertEqual((restored/item["key"]).read_bytes(), self.payload)
            self.assertEqual(item["sha256"], hashlib.sha256(self.payload).hexdigest())
        with self.assertRaises(FileExistsError):
            restore(archive, manifest, restored)

    def test_sha_mismatch_cannot_create_restore_directory(self):
        archive, manifest = self.archive()
        manifest["sha256"] = "0"*64
        restored = self.root / "restored"
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            restore(archive, manifest, restored)
        self.assertFalse(restored.exists())

    def test_links_traversal_duplicates_and_extra_files_rejected_before_restore(self):
        for key, kind in [("../outside", tarfile.REGTYPE),
                          ("clean/events/event_date=2026-10-12/events.parquet", tarfile.REGTYPE),
                          ("clean/events/event_date=2026-10-12/link", tarfile.SYMTYPE),
                          (".env", tarfile.REGTYPE)]:
            with self.subTest(key=key, kind=kind):
                member = tarfile.TarInfo(key)
                member.type = kind
                member.size = 8 if kind == tarfile.REGTYPE else 0
                member.linkname = "../../outside"
                archive, manifest = self.archive(extra=member)
                with self.assertRaises(ValueError):
                    restore(archive, manifest, self.root/"restored")
                self.assertFalse((self.root/"restored").exists())

    def test_missing_clean_day_is_not_replaced_with_synthetic_data(self):
        archive, manifest = self.archive(omit=self.days[2])
        with self.assertRaisesRegex(ValueError, "missing"):
            restore(archive, manifest, self.root/"restored")

    def test_manifest_rejects_unsorted_or_discontinuous_days(self):
        _, manifest = self.archive()
        path = self.root/"manifest.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        self.assertEqual(manifest_values(path), manifest)
        manifest["days"][3] = manifest["days"][2]
        path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "consecutive"):
            manifest_values(path)

    def test_private_api_authorization_removed_on_asset_host_redirect(self):
        request = Request("https://api.github.com/repos/a/b/releases/assets/123",
                          headers={"Authorization":"Bearer PRIVATE", "Accept":"application/octet-stream"})
        redirected = ReleaseRedirect().redirect_request(request, None, 302, "Found", {},
                                                       "https://release-assets.githubusercontent.com/archive")
        self.assertIsNone(redirected.get_header("Authorization"))
        self.assertEqual(redirected.get_header("Accept"), "application/octet-stream")

    def test_asset_download_error_reports_only_status_or_type_without_sensitive_text(self):
        _, manifest = self.archive()
        sensitive = "https://private.invalid/archive?token=DO-NOT-LOG"
        for error, detail in [(HTTPError(sensitive, 404, sensitive, {}, None), "HTTP 404"),
                              (URLError(sensitive), "URLError")]:
            with self.subTest(detail=detail):
                target = self.root/"downloaded.tar"
                opener = Mock()
                opener.open.side_effect = error
                with patch.dict("os.environ", {"GITHUB_REPOSITORY":"owner/private", "GITHUB_TOKEN":"DO-NOT-LOG"}), \
                     patch("lab4_input.build_opener", return_value=opener), \
                     self.assertRaises(RuntimeError) as caught:
                    download_asset(manifest, target)
                self.assertIn(detail, str(caught.exception))
                self.assertNotIn("DO-NOT-LOG", str(caught.exception))
                self.assertNotIn("https://", str(caught.exception))
                self.assertFalse(target.exists())


if __name__ == "__main__":
    unittest.main()
