import copy
import hashlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from announcement_fixtures import FakeS3, announcement_bytes
from dod_contract_enrichment import lookup_contract_announcements
from publish_runtime_release import DATA_FILES, announcement_entry_from_main_candidate, publish


class AnnouncementCandidateTests(unittest.TestCase):
    def setUp(self):
        self.s3 = FakeS3()
        self.key = "app_cache/dod_contract_announcements.parquet"
        self.source_key = "mimir/releases/run-123/manifest.json"
        old = announcement_bytes()
        self.old_version = self.s3.seed(self.key, old)
        self.new = announcement_bytes(("ANN-OLD", "ANN-NEW"))
        self.new_version = self.s3.seed(self.key, self.new)
        self.source = {"etl_run_id": "run-123", "files": [{
            "local_path": "dod_contract_announcements.parquet", "s3_key": self.key,
            "s3_version_id": self.new_version, "size": len(self.new),
            "sha256": hashlib.sha256(self.new).hexdigest(),
        }]}
        self.s3.seed(self.source_key, json.dumps(self.source).encode())
        files = []
        for name in DATA_FILES:
            key = f"unchanged/{name}"
            body = (name + " financial-source-unchanged").encode()
            version = self.s3.seed(key, body)
            files.append({"local_path": f"data/{name}", "s3_key": key,
                          "s3_version_id": version, "size": len(body),
                          "sha256": hashlib.sha256(body).hexdigest()})
        files.append({"local_path": "data/dod_contract_announcements.parquet", "s3_key": self.key,
                      "s3_version_id": self.old_version, "size": len(old),
                      "sha256": hashlib.sha256(old).hexdigest()})
        self.base = {"release_id": "ask-base", "metric_release_id": "metrics-retained",
                     "derived_release": {"financial_pack": "retained"}, "files": files}
        self.s3.seed("ask_mimir/runtime/current_manifest.json", json.dumps(self.base).encode())

    def test_main_pin_survives_another_daily_collection_before_ask_build(self):
        later = self.s3.seed(self.key, announcement_bytes(("ANN-OLD", "ANN-NEW", "ANN-LATER")))
        with patch.dict(os.environ, {"ETL_AUTOMATION_RUN_ID": "run-123"}):
            entry = announcement_entry_from_main_candidate(self.s3, "bucket", self.source_key)
        self.assertEqual(entry["s3_version_id"], self.new_version)
        self.assertNotEqual(entry["s3_version_id"], later)

    def test_candidate_contains_new_site_evidence_and_preserves_all_other_inputs(self):
        session = MagicMock()
        session.return_value.client.return_value = self.s3
        with patch("publish_runtime_release.boto3.Session", session), \
             patch.dict(os.environ, {"ETL_AUTOMATION_RUN_ID": "run-123"}), \
             patch("urllib.request.urlopen", side_effect=AssertionError("No deployments")):
            result = publish("bucket", None, domains={"announcements"}, verify_local_inputs=False,
                             announcement_source_manifest_key=self.source_key)
        candidate = json.loads(self.s3._object(result["immutable_manifest_key"])[1]["body"])
        unchanged = lambda entries: {row["local_path"]: row for row in entries
                                      if row["local_path"] != "data/dod_contract_announcements.parquet"}
        self.assertEqual(unchanged(candidate["files"]), unchanged(self.base["files"]))
        self.assertEqual(candidate["metric_release_id"], self.base["metric_release_id"])
        self.assertEqual(candidate["derived_release"], self.base["derived_release"])
        self.assertEqual(candidate["etl_run_id"], "run-123")
        self.assertNotIn("ask_mimir/runtime/current_manifest.json", self.s3.puts)
        self.assertFalse(result["promoted"])
        entry = next(row for row in candidate["files"] if row["local_path"].endswith("dod_contract_announcements.parquet"))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "new.parquet"
            self.s3.download_file("bucket", entry["s3_key"], str(path), ExtraArgs={"VersionId": entry["s3_version_id"]})
            rows = lookup_contract_announcements(path, "FA123426C0001")
        self.assertEqual({row["announcement_id"] for row in rows}, {"ANN-OLD", "ANN-NEW"})
        self.assertTrue(all(row["announced_value_usd"] == 2000000.0 for row in rows))
        self.assertTrue(all(row["obligated_at_announcement_usd"] == 100000.0 for row in rows))

    def test_older_input_without_sha_metadata_is_verified_by_streaming_exact_pinned_version(self):
        self.source["files"][0].pop("sha256")
        self.s3.seed(self.source_key, json.dumps(self.source).encode())
        entry = announcement_entry_from_main_candidate(self.s3, "bucket", self.source_key)
        self.assertEqual(entry["sha256"], hashlib.sha256(self.new).hexdigest())

    def test_invalid_main_pins_fail_before_candidate_or_current_writes(self):
        for field, value in (("s3_version_id", "null"), ("s3_key", "unexpected/file"),
                             ("size", 1), ("sha256", "0" * 64)):
            with self.subTest(field=field):
                source = copy.deepcopy(self.source)
                source["files"][0][field] = value
                self.s3.seed(self.source_key, json.dumps(source).encode())
                with self.assertRaises(RuntimeError):
                    announcement_entry_from_main_candidate(self.s3, "bucket", self.source_key)
                self.assertEqual(self.s3.puts, [])

    def test_cross_run_and_mutable_sources_are_rejected(self):
        with patch.dict(os.environ, {"ETL_AUTOMATION_RUN_ID": "another-run"}):
            with self.assertRaisesRegex(RuntimeError, "different ETL run"):
                announcement_entry_from_main_candidate(self.s3, "bucket", self.source_key)
        with self.assertRaisesRegex(RuntimeError, "immutable Main"):
            announcement_entry_from_main_candidate(self.s3, "bucket", "mimir/runtime/candidate_manifest.json")

    def test_duplicate_announcement_entries_are_rejected(self):
        self.source["files"].append(copy.deepcopy(self.source["files"][0]))
        self.s3.seed(self.source_key, json.dumps(self.source).encode())
        with self.assertRaisesRegex(RuntimeError, "exactly one"):
            announcement_entry_from_main_candidate(self.s3, "bucket", self.source_key)

    def test_etl_input_cannot_be_directly_promoted_to_a_separate_runtime_pointer(self):
        session = MagicMock()
        session.return_value.client.return_value = self.s3
        with patch("publish_runtime_release.boto3.Session", session):
            with self.assertRaisesRegex(RuntimeError, "candidate-only"):
                publish("bucket", None, domains={"announcements"}, promote=True,
                        announcement_source_manifest_key=self.source_key)
        self.assertEqual(self.s3.puts, [])


if __name__ == "__main__":
    unittest.main()
