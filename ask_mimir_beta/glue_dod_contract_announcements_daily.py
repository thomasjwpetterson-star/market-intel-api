"""Collect daily announcements for the next validated platform release.

This job updates a versioned input, not a production release pointer. Main and
Ask both consume that input through their normal validated ETL release. A feed
poll must never redeploy either service or publish a separate runtime release.
"""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import boto3
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from ingest_dod_contract_announcements import ingest


SILVER_KEY = "silver/dod/ref_contract_announcements/dod_contract_announcements.parquet"
APP_CACHE_KEY = "app_cache/dod_contract_announcements.parquet"
MAX_CACHE_BYTES = 64 * 1024 * 1024
MAX_CACHE_ROWS = 200_000
HASH_CHUNK_BYTES = 1024 * 1024
REQUIRED_COLUMNS = {
    "announcement_id", "announcement_date", "service", "entry_index",
    "entry_type", "recipient_text", "primary_contract_id", "contract_ids",
    "announced_value_usd", "obligated_at_announcement_usd", "work_locations",
    "completion_text", "competition_text", "contracting_activity", "description",
    "search_text", "source_title", "source_url", "source_published_at",
    "source_content_sha256",
}


def _sha256(stream: Any) -> str:
    digest = hashlib.sha256()
    count = 0
    while chunk := stream.read(HASH_CHUNK_BYTES):
        count += len(chunk)
        if count > MAX_CACHE_BYTES:
            raise RuntimeError("Announcement input exceeds the bounded file-size gate")
        digest.update(chunk)
    return digest.hexdigest()


def _missing(exc: ClientError) -> bool:
    return str(exc.response.get("Error", {}).get("Code", "")) in {"404", "NoSuchKey", "NotFound"}


def _download_existing(s3: Any, bucket: str, destination: Path) -> bool:
    # Recover from a missing silver copy without discarding published history.
    for key in (SILVER_KEY, APP_CACHE_KEY):
        try:
            s3.download_file(bucket, key, str(destination))
            if destination.stat().st_size > MAX_CACHE_BYTES:
                raise RuntimeError("Announcement history exceeds the bounded file-size gate")
            return True
        except ClientError as exc:
            if not _missing(exc):
                raise
    return False


def _announcement_ids(path: Path) -> set[str]:
    parquet = pq.ParquetFile(path)
    if not 0 < parquet.metadata.num_rows <= MAX_CACHE_ROWS:
        raise RuntimeError("Announcement input has an invalid or excessive row count")
    names = parquet.schema_arrow.names
    if "announcement_id" not in names:
        raise RuntimeError("Announcement history lacks its record ID column")
    column = parquet.schema.names.index("announcement_id")
    for group in range(parquet.metadata.num_row_groups):
        if parquet.metadata.row_group(group).column(column).total_uncompressed_size > 32 * 1024 * 1024:
            raise RuntimeError("Announcement ID column exceeds the bounded decode gate")
    ids: set[str] = set()
    for batch in parquet.iter_batches(batch_size=2048, columns=["announcement_id"]):
        for value in batch.column(0).to_pylist():
            if not isinstance(value, str) or not value.strip() or len(value) > 128 or value in ids:
                raise RuntimeError("Announcement input has a missing or duplicate ID")
            ids.add(value)
    return ids


def _validated_metadata(path: Path, ingestion: Dict[str, Any], history_ids: set[str]) -> Dict[str, str]:
    if not path.is_file() or not ingestion.get("total_entries"):
        raise RuntimeError("DoD announcement refresh produced no serving records")
    if not 0 < path.stat().st_size <= MAX_CACHE_BYTES:
        raise RuntimeError("Announcement input exceeds the bounded file-size gate")
    if ingestion.get("failures"):
        raise RuntimeError("Announcement fetch failures cannot enter a serving release")
    parquet = pq.ParquetFile(path)
    missing = REQUIRED_COLUMNS - set(parquet.schema_arrow.names)
    if missing:
        raise RuntimeError("Announcement input lacks serving columns: " + ", ".join(sorted(missing)))
    ids = _announcement_ids(path)
    if len(ids) != int(ingestion["total_entries"]):
        raise RuntimeError("Announcement row count differs from ingestion evidence")
    if not history_ids.issubset(ids):
        raise RuntimeError("Announcement refresh would discard historical records")
    with path.open("rb") as stream:
        sha256 = _sha256(stream)
    if ingestion.get("parquet_sha256") and ingestion["parquet_sha256"] != sha256:
        raise RuntimeError("Announcement content hash differs from ingestion evidence")
    schema = [(field.name, str(field.type)) for field in parquet.schema_arrow]
    return {
        "sha256": sha256,
        "row-count": str(len(ids)),
        "schema-sha256": hashlib.sha256(json.dumps(schema, separators=(",", ":")).encode()).hexdigest(),
        "generated-at": str(ingestion.get("generated_at") or datetime.now(timezone.utc).isoformat()),
        "source-release": str(ingestion.get("release_id") or "daily-dod-announcements"),
    }


def stage_serving_cache(s3: Any, bucket: str, path: Path, ingestion: Dict[str, Any],
                        history_ids: set[str]) -> Dict[str, Any]:
    """Update only changed, validated input; failed uploads remain retryable."""
    metadata = _validated_metadata(path, ingestion, history_ids)
    previous_sha = None
    try:
        response = s3.get_object(Bucket=bucket, Key=APP_CACHE_KEY)
    except ClientError as exc:
        if not _missing(exc):
            raise
    else:
        body = response["Body"]
        try:
            previous_sha = _sha256(body)
        finally:
            body.close()
    changed = previous_sha != metadata["sha256"]
    if changed:
        s3.upload_file(str(path), bucket, APP_CACHE_KEY, ExtraArgs={"Metadata": metadata})
    # A no-change poll still reports the existing S3 version for auditability.
    remote = s3.head_object(Bucket=bucket, Key=APP_CACHE_KEY)
    version = str(remote.get("VersionId") or "").strip()
    if not version or version == "null":
        raise RuntimeError("S3 versioning is required for the announcement input")
    if int(remote.get("ContentLength", 0)) != path.stat().st_size:
        raise RuntimeError("Staged announcement size differs from validated input")
    return {
        "status": "updated" if changed else "unchanged", "data_changed": changed,
        "app_cache_key": APP_CACHE_KEY, "s3_version_id": version,
        "sha256": metadata["sha256"], "row_count": int(metadata["row-count"]),
        "activation": "next_validated_platform_release", "services_redeployed": False,
    }


def run(*, bucket: str, since_days: int = 7, max_articles: int = 20,
        ask_mimir_hook_secret: str = "", main_api_hook_secret: str = "") -> Dict[str, Any]:
    # Legacy hook arguments remain accepted for existing Glue job definitions,
    # but are deliberately unused. No Secrets Manager client is created.
    s3 = boto3.Session(region_name="us-east-1").client("s3")
    with tempfile.TemporaryDirectory(prefix="mimir-dod-announcements-") as directory:
        output_dir = Path(directory)
        path = output_dir / "dod_contract_announcements.parquet"
        history_loaded = _download_existing(s3, bucket, path)
        history_ids = _announcement_ids(path) if history_loaded else set()
        ingestion = ingest(output_dir, since_days=since_days, max_articles=max_articles,
                           bucket=bucket, fail_on_fetch_error=True)
        publication = stage_serving_cache(s3, bucket, path, ingestion, history_ids)
    return {"history_loaded": history_loaded, "ingestion": ingestion, "publication": publication}


def main() -> None:
    from awsglue.utils import getResolvedOptions

    arguments = getResolvedOptions(sys.argv, ["BUCKET", "SINCE_DAYS", "MAX_ARTICLES"])
    print(json.dumps(run(bucket=arguments["BUCKET"], since_days=int(arguments["SINCE_DAYS"]),
                         max_articles=int(arguments["MAX_ARTICLES"])), indent=2))


if __name__ == "__main__":
    main()
