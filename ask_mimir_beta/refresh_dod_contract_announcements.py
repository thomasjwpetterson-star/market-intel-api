"""Collect DoD announcements for the next validated platform release."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Dict

import boto3

from bootstrap_data import DEFAULT_BUCKET
from ingest_dod_contract_announcements import ingest
from glue_dod_contract_announcements_daily import (
    _announcement_ids,
    _download_existing,
    stage_serving_cache,
)


APP_CACHE_KEY = "app_cache/dod_contract_announcements.parquet"


def _session(profile: str | None) -> boto3.Session:
    return boto3.Session(profile_name=profile) if profile else boto3.Session()


def refresh(
    output_dir: Path,
    *,
    bucket: str = DEFAULT_BUCKET,
    profile: str | None = None,
    since_days: int = 7,
    max_articles: int = 20,
    promote: bool = False,
    allow_partial: bool = False,
    ask_mimir_deploy_hook_url: str | None = None,
    main_api_deploy_hook_url: str | None = None,
) -> Dict[str, Any]:
    if promote or ask_mimir_deploy_hook_url or main_api_deploy_hook_url:
        raise RuntimeError("Direct announcement activation is disabled; use the validated platform ETL release")
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = output_dir / "dod_contract_announcements.parquet"
    session = _session(profile)
    s3 = session.client("s3", region_name=os.getenv("AWS_REGION", "us-east-1"))
    history_loaded = _download_existing(s3, bucket, parquet_path)
    history_ids = _announcement_ids(parquet_path) if history_loaded else set()

    ingestion = ingest(
        output_dir,
        since_days=since_days,
        max_articles=max_articles,
        bucket=bucket,
        profile=profile,
        fail_on_fetch_error=not allow_partial,
    )
    if not parquet_path.exists() or not ingestion.get("total_entries"):
        raise RuntimeError("DoD announcement refresh produced no serving records")

    publication = stage_serving_cache(s3, bucket, parquet_path, ingestion, history_ids)

    return {
        "history_loaded": history_loaded,
        "ingestion": ingestion,
        "app_cache_key": APP_CACHE_KEY,
        "publication": publication,
        "main_api_deploy_status": None,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--bucket", default=os.getenv("ASK_MIMIR_BUCKET", DEFAULT_BUCKET))
    parser.add_argument("--profile")
    parser.add_argument("--since-days", type=int, default=7)
    parser.add_argument("--max-articles", type=int, default=20)
    parser.add_argument("--promote", action="store_true", help="Deprecated; direct activation is rejected.")
    parser.add_argument("--allow-partial", action="store_true")
    args = parser.parse_args()

    common = {
        "bucket": args.bucket,
        "profile": args.profile,
        "since_days": args.since_days,
        "max_articles": args.max_articles,
        "promote": args.promote,
        "allow_partial": args.allow_partial,
    }
    if args.output_dir:
        result = refresh(args.output_dir.resolve(), **common)
    else:
        with tempfile.TemporaryDirectory(prefix="mimir-dod-announcements-") as directory:
            result = refresh(Path(directory), **common)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
