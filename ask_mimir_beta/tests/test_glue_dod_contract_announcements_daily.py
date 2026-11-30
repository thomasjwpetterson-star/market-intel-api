import hashlib
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from announcement_fixtures import FakeS3, announcement_bytes
from glue_dod_contract_announcements_daily import APP_CACHE_KEY, SILVER_KEY, _download_existing, run, stage_serving_cache


class GlueDodContractAnnouncementTests(unittest.TestCase):
    def _run(self, previous, incoming, *, silver=None, ingestion_overrides=None):
        s3 = FakeS3()
        if previous is not None:
            s3.seed(APP_CACHE_KEY, previous)
        if silver is not None or previous is not None:
            s3.seed(SILVER_KEY, silver if silver is not None else previous)

        def ingest(output, **kwargs):
            self.assertTrue(kwargs["fail_on_fetch_error"])
            (output / "dod_contract_announcements.parquet").write_bytes(incoming)
            import pyarrow.parquet as pq
            evidence = {"total_entries": pq.ParquetFile(output / "dod_contract_announcements.parquet").metadata.num_rows,
                        "parquet_sha256": hashlib.sha256(incoming).hexdigest()}
            return {**evidence, **(ingestion_overrides or {})}

        session = MagicMock()
        session.return_value.client.return_value = s3
        with patch("glue_dod_contract_announcements_daily.boto3.Session", session), \
             patch("glue_dod_contract_announcements_daily.ingest", side_effect=ingest), \
             patch("urllib.request.urlopen", side_effect=AssertionError("No deploy hooks allowed")):
            result = run(bucket="bucket", ask_mimir_hook_secret="legacy-unused", main_api_hook_secret="legacy-unused")
        session.return_value.client.assert_called_once_with("s3")
        self.assertEqual(s3.puts, [])
        return s3, result

    def test_unchanged_content_creates_no_upload_pointer_or_deployment(self):
        body = announcement_bytes()
        s3, result = self._run(body, body)
        self.assertFalse(result["publication"]["data_changed"])
        self.assertFalse(result["publication"]["services_redeployed"])
        self.assertEqual(s3.uploads, [])

    def test_changed_content_updates_only_versioned_etl_input_with_validation_metadata(self):
        old, new = announcement_bytes(), announcement_bytes(("ANN-OLD", "ANN-NEW"))
        s3, result = self._run(old, new)
        self.assertEqual([row["key"] for row in s3.uploads], [APP_CACHE_KEY])
        self.assertEqual(s3.uploads[0]["metadata"]["sha256"], hashlib.sha256(new).hexdigest())
        self.assertEqual(s3.uploads[0]["metadata"]["row-count"], "2")
        self.assertTrue(result["publication"]["data_changed"])
        self.assertEqual(result["publication"]["activation"], "next_validated_platform_release")

    def test_retry_recovers_when_silver_is_newer_than_failed_app_cache_upload(self):
        old, new = announcement_bytes(), announcement_bytes(("ANN-OLD", "ANN-NEW"))
        s3, result = self._run(old, new, silver=new)
        self.assertTrue(result["publication"]["data_changed"])
        self.assertEqual(len(s3.uploads), 1)

    def test_first_collection_can_stage_a_new_validated_input(self):
        s3, result = self._run(None, announcement_bytes())
        self.assertFalse(result["history_loaded"])
        self.assertEqual(len(s3.uploads), 1)

    def test_missing_silver_recovers_published_history(self):
        s3 = FakeS3()
        body = announcement_bytes()
        s3.seed(APP_CACHE_KEY, body)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.parquet"
            self.assertTrue(_download_existing(s3, "bucket", path))
            self.assertEqual(path.read_bytes(), body)

    def test_invalid_inputs_never_replace_the_published_etl_input(self):
        invalid = [
            (announcement_bytes(("A", "A")), {"total_entries": 2}, "duplicate"),
            (announcement_bytes(drop=("source_url",)), {"total_entries": 1}, "serving columns"),
            (announcement_bytes(), {"total_entries": 3}, "row count"),
            (announcement_bytes(), {"total_entries": 1, "parquet_sha256": "0" * 64}, "content hash"),
            (announcement_bytes(), {"total_entries": 1, "failures": ["fetch failed"]}, "fetch failures"),
            (announcement_bytes(), {"total_entries": 0}, "no serving records"),
        ]
        for body, evidence, error in invalid:
            with self.subTest(error=error), tempfile.TemporaryDirectory() as directory:
                s3 = FakeS3()
                previous = announcement_bytes(("PREVIOUS",))
                version = s3.seed(APP_CACHE_KEY, previous)
                path = Path(directory) / "bad.parquet"
                path.write_bytes(body)
                with self.assertRaisesRegex(RuntimeError, error):
                    stage_serving_cache(s3, "bucket", path, evidence, set())
                self.assertEqual(s3.uploads, [])
                self.assertEqual(s3.latest[APP_CACHE_KEY], version)

    def test_lost_history_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError, "discard historical"):
            self._run(announcement_bytes(("OLD",)), announcement_bytes(("NEW",)))

    def test_failed_upload_is_not_reported_as_success_or_activation(self):
        with tempfile.TemporaryDirectory() as directory:
            s3 = FakeS3()
            original = s3.seed(APP_CACHE_KEY, announcement_bytes())
            s3.fail_upload = True
            path = Path(directory) / "new.parquet"
            path.write_bytes(announcement_bytes(("ANN-OLD", "ANN-NEW")))
            with self.assertRaisesRegex(RuntimeError, "upload interrupted"):
                stage_serving_cache(s3, "bucket", path, {"total_entries": 2}, {"ANN-OLD"})
            self.assertEqual(s3.latest[APP_CACHE_KEY], original)
            self.assertEqual(s3.puts, [])

    def test_file_and_row_guards_fail_before_any_upload(self):
        for guard in ("MAX_CACHE_BYTES", "MAX_CACHE_ROWS"):
            with self.subTest(guard=guard), patch("glue_dod_contract_announcements_daily." + guard, 1):
                with self.assertRaises(RuntimeError):
                    self._run(None, announcement_bytes(("A", "B")))


if __name__ == "__main__":
    unittest.main()
