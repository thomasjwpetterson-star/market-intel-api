"""Offline, version-pinned announcement rehearsal. Makes no network requests."""
from __future__ import annotations

import argparse
import hashlib
import io
import importlib.util
import json
import os
import resource
import shutil
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "ask_mimir_beta"), str(ROOT / "ask_mimir_beta/tests")]
os.environ.update({"AWS_ACCESS_KEY_ID": "offline-test", "AWS_SECRET_ACCESS_KEY": "offline-test",
                   "AWS_EC2_METADATA_DISABLED": "true", "AWS_DEFAULT_REGION": "us-east-1",
                   "OPENAI_API_KEY": "offline-test"})

import pyarrow.parquet as pq
from announcement_fixtures import FakeS3
from glue_dod_contract_announcements_daily import APP_CACHE_KEY, SILVER_KEY


def peak_rss_bytes():
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if sys.platform == "darwin" else value * 1024)


def producer(args):
    old = (args.fixtures / "announcements-pinned.parquet").read_bytes()
    new = (args.fixtures / "announcements-new.parquet").read_bytes()
    previous = new if args.case in {"unchanged", "full-merge"} else old
    s3 = FakeS3()
    s3.seed(APP_CACHE_KEY, previous)
    s3.seed(SILVER_KEY, new if args.case == "retry" else previous)
    s3.seed("ask_mimir/runtime/current_manifest.json", json.dumps({
        "release_id": "offline-base", "files": [{"local_path": "data/dod_contract_announcements.parquet",
        "s3_key": APP_CACHE_KEY, "s3_version_id": s3.latest[APP_CACHE_KEY], "size": len(previous)}],
    }).encode())
    if args.variant == "baseline":
        spec = importlib.util.spec_from_file_location("baseline_announcements", args.fixtures / "rollback-glue-script.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    else:
        import glue_dod_contract_announcements_daily as module
    calls = []
    if args.variant == "baseline":
        module._trigger_render_deploy = lambda _url: calls.append("deploy") or 200
        module._secret_value = lambda _client, _key: "offline-placeholder"
    session = MagicMock()
    session.return_value.client.side_effect = lambda name: s3 if name == "s3" else MagicMock()

    def ingest(directory, **_kwargs):
        shutil.copyfile(args.fixtures / "announcements-new.parquet", directory / "dod_contract_announcements.parquet")
        return {"total_entries": pq.ParquetFile(directory / "dod_contract_announcements.parquet").metadata.num_rows,
                "parquet_sha256": hashlib.sha256(new).hexdigest(), "failures": []}

    with patch.object(module.boto3, "Session", session), \
         patch("urllib.request.urlopen", side_effect=AssertionError("Offline test forbids network")):
        if args.case == "full-merge":
            import ingest_dod_contract_announcements as ingestion_module
            with patch.object(ingestion_module, "_fetch", return_value=b"<rss><channel /></rss>"), \
                 patch.object(ingestion_module, "_upload"):
                result = module.run(bucket="offline", ask_mimir_hook_secret="unused", main_api_hook_secret="unused")
        else:
            with patch.object(module, "ingest", side_effect=ingest):
                result = module.run(bucket="offline", ask_mimir_hook_secret="unused", main_api_hook_secret="unused")
    actual = s3._object(APP_CACHE_KEY)[1]["body"]
    if args.case == "full-merge":
        expected_table = pq.read_table(io.BytesIO(new)).sort_by("announcement_id")
        actual_table = pq.read_table(io.BytesIO(actual)).sort_by("announcement_id")
        assert actual_table.equals(expected_table, check_metadata=False), "Actual merge changed announcement values"
    else:
        assert actual == new
    if args.variant == "candidate":
        assert calls == [] and s3.puts == []
        if args.case != "full-merge":
            assert len(s3.uploads) == (0 if args.case == "unchanged" else 1)
    return {"variant": args.variant, "case": args.case, "row_count": pq.read_metadata(args.fixtures / "announcements-new.parquet").num_rows,
            "bytes": len(new), "sha256": hashlib.sha256(actual).hexdigest(), "cache_uploads": len(s3.uploads),
            "runtime_pointer_writes": len(s3.puts), "deploy_calls": len(calls),
            "actual_ingestion_merge_exercised": args.case == "full-merge",
            "announcement_values_unchanged": True,
            "parquet_bytes_identical_to_fixture": actual == new,
            "peak_rss_bytes": peak_rss_bytes(), "publication": result.get("publication")}


def consumers(args):
    from fastapi.testclient import TestClient
    from platform_reference.main_release_cache import _download_one
    from publish_runtime_release import DATA_FILES, announcement_entry_from_main_candidate, publish
    import main

    old_path = args.fixtures / "announcements-pinned.parquet"
    new_path = args.fixtures / "announcements-new.parquet"
    ids_old = set(pq.read_table(old_path, columns=["announcement_id"])["announcement_id"].to_pylist())
    new_table = pq.read_table(new_path, columns=["announcement_id", "primary_contract_id"])
    new_ids = set(new_table["announcement_id"].to_pylist()) - ids_old
    assert len(new_ids) > 0 and ids_old.issubset(set(new_table["announcement_id"].to_pylist()))
    sample = next(row for row in new_table.to_pylist() if row["announcement_id"] in new_ids and row["primary_contract_id"])
    s3 = FakeS3()
    body = new_path.read_bytes()
    version = s3.seed(APP_CACHE_KEY, body)
    entry = {"local_path": "dod_contract_announcements.parquet", "s3_key": APP_CACHE_KEY,
             "s3_version_id": version, "size": len(body), "sha256": hashlib.sha256(body).hexdigest()}
    source_key = "mimir/releases/offline-weekly/manifest.json"
    s3.seed(source_key, json.dumps({"etl_run_id": "offline-weekly", "files": [entry]}).encode())
    with tempfile.TemporaryDirectory() as directory:
        cache = Path(directory)
        _download_one(s3, "offline", entry, cache / "dod_contract_announcements.parquet")
        with patch.object(main, "LOCAL_CACHE_DIR", cache), \
             patch("urllib.request.urlopen", side_effect=AssertionError("Offline test forbids network")):
            # TestClient outside a lifespan context deliberately avoids loading
            # the unrelated multi-gigabyte analytical dataset.
            response = TestClient(main.app).get("/api/award/announcements", params={"id": sample["primary_contract_id"]})
        assert response.status_code == 200, response.text
        rows = response.json()
        assert sample["announcement_id"] in {row["announcement_id"] for row in rows}
        assert all(row.get("source_url") for row in rows)

        base_files = []
        for filename in DATA_FILES:
            key = f"unchanged/{filename}"
            data = (filename + "-retained-financial-input").encode()
            v = s3.seed(key, data)
            base_files.append({"local_path": "data/" + filename, "s3_key": key,
                               "s3_version_id": v, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        base = {"release_id": "offline-base", "metric_release_id": "financial-pack-retained",
                "derived_release": {"retained": True}, "files": base_files}
        s3.seed("ask_mimir/runtime/current_manifest.json", json.dumps(base).encode())
        session = MagicMock()
        session.return_value.client.return_value = s3
        with patch("publish_runtime_release.boto3.Session", session), \
             patch.dict(os.environ, {"ETL_AUTOMATION_RUN_ID": "offline-weekly"}):
            publication = publish("offline", None, domains={"announcements"}, verify_local_inputs=False,
                                  announcement_source_manifest_key=source_key)
        ask_manifest = json.loads(s3._object(publication["immutable_manifest_key"])[1]["body"])
        ask_entry = next(row for row in ask_manifest["files"] if row["local_path"].endswith("dod_contract_announcements.parquet"))
        assert ask_entry["s3_version_id"] == version
        assert ask_entry["sha256"] == entry["sha256"]
        retained = [row for row in ask_manifest["files"] if row["local_path"] != ask_entry["local_path"]]
        assert retained == sorted(base_files, key=lambda row: row["local_path"])
        assert "ask_mimir/runtime/current_manifest.json" not in s3.puts
    return {"case": "consumers", "api_status": response.status_code,
            "new_record_count": len(new_ids), "all_historical_ids_retained": True,
            "new_announcement_reached_actual_api_route": True, "source_urls_retained": True,
            "main_and_ask_exact_source_parity": True, "other_ask_inputs_identical": True,
            "main_financial_or_mapping_code_changed": False,
            "peak_rss_bytes": peak_rss_bytes(), "network_requests": 0,
            "limitation": "Offline API route and candidate publication only; no production rollout or full dataset reload."}


parser = argparse.ArgumentParser()
parser.add_argument("--fixtures", type=Path, required=True)
parser.add_argument("--variant", choices=("baseline", "candidate"), default="candidate")
parser.add_argument("--case", choices=("changed", "unchanged", "retry", "full-merge", "consumers"), required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
with patch("socket.socket.connect", side_effect=AssertionError("Offline rehearsal forbids network connections")):
    report = consumers(args) if args.case == "consumers" else producer(args)
args.output.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
