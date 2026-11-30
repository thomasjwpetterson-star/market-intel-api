import tempfile
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from announcement_fixtures import FakeS3, announcement_bytes
from glue_dod_contract_announcements_daily import APP_CACHE_KEY, SILVER_KEY
from refresh_dod_contract_announcements import refresh


class RefreshDodContractAnnouncementsTests(unittest.TestCase):
    def test_manual_refresh_stages_changed_input_without_activating_runtime(self):
        s3 = FakeS3()
        s3.seed(SILVER_KEY, announcement_bytes())
        s3.seed(APP_CACHE_KEY, announcement_bytes())
        session = MagicMock()
        session.return_value.client.return_value = s3

        def ingest(output, **_kwargs):
            (output / "dod_contract_announcements.parquet").write_bytes(announcement_bytes(("ANN-OLD", "ANN-NEW")))
            return {"total_entries": 2}

        with tempfile.TemporaryDirectory() as directory, \
             patch("refresh_dod_contract_announcements._session", session), \
             patch("refresh_dod_contract_announcements.ingest", side_effect=ingest), \
             patch("urllib.request.urlopen", side_effect=AssertionError("No deployments")):
            result = refresh(Path(directory), bucket="bucket")
        self.assertTrue(result["publication"]["data_changed"])
        self.assertIsNone(result["main_api_deploy_status"])
        self.assertEqual(s3.puts, [])

    def test_legacy_direct_activation_flags_fail_before_any_ingestion_or_write(self):
        for flags in ({"promote": True}, {"ask_mimir_deploy_hook_url": "https://example.test/hook"},
                      {"main_api_deploy_hook_url": "https://example.test/hook"}):
            with self.subTest(flags=flags), tempfile.TemporaryDirectory() as directory, \
                 patch("refresh_dod_contract_announcements._session") as session:
                with self.assertRaisesRegex(RuntimeError, "validated platform ETL"):
                    refresh(Path(directory), bucket="bucket", **flags)
                session.assert_not_called()


if __name__ == "__main__":
    unittest.main()
