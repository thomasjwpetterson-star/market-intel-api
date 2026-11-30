import hashlib
import io
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError


def announcement_bytes(ids=("ANN-OLD",), *, description="Engine support", drop=()):
    records = []
    for number, identity in enumerate(ids):
        row = {
            "announcement_id": identity, "announcement_date": "2026-11-29",
            "service": "AIR FORCE", "entry_index": number, "entry_type": "award",
            "recipient_text": "Example Corp", "primary_contract_id": "FA1234-26-C-0001",
            "contract_ids": ["FA1234-26-C-0001"], "announced_value_usd": 2000000.0,
            "obligated_at_announcement_usd": 100000.0, "work_locations": "Ohio",
            "completion_text": "2030", "competition_text": "Two offers",
            "contracting_activity": "Air Force", "description": description,
            "search_text": description.upper(), "source_title": "Official contracts",
            "source_url": "https://www.defense.gov/News/Contracts/example",
            "source_published_at": "2026-11-29T20:00:00Z", "source_content_sha256": "a" * 64,
        }
        records.append({key: value for key, value in row.items() if key not in drop})
    output = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(records), output, compression="zstd")
    return output.getvalue()


class FakeS3:
    """Version-aware disk/network substitute; never calls AWS."""
    def __init__(self):
        self.objects = {}
        self.latest = {}
        self.calls = []
        self.uploads = []
        self.puts = []
        self.fail_upload = False

    def seed(self, key, body, metadata=None, version=None):
        version = version or f"v{len(self.objects) + 1}"
        self.objects[(key, version)] = {"body": body, "metadata": metadata or {}}
        self.latest[key] = version
        return version

    def _object(self, key, version=None):
        try:
            version = version or self.latest[key]
            return version, self.objects[(key, version)]
        except KeyError:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")

    def get_object(self, Bucket, Key, VersionId=None):
        self.calls.append(("get", Key, VersionId))
        version, value = self._object(Key, VersionId)
        return {"Body": io.BytesIO(value["body"]), "VersionId": version,
                "ETag": hashlib.md5(value["body"]).hexdigest()}

    def head_object(self, Bucket, Key, VersionId=None, **_kwargs):
        self.calls.append(("head", Key, VersionId))
        version, value = self._object(Key, VersionId)
        return {"ContentLength": len(value["body"]), "VersionId": version,
                "ETag": '"' + hashlib.md5(value["body"]).hexdigest() + '"',
                "Metadata": value["metadata"], "LastModified": datetime.now(timezone.utc)}

    def download_file(self, bucket, key, destination, ExtraArgs=None):
        version = (ExtraArgs or {}).get("VersionId")
        self.calls.append(("download", key, version))
        Path(destination).write_bytes(self._object(key, version)[1]["body"])

    def upload_file(self, filename, bucket, key, ExtraArgs=None):
        if self.fail_upload:
            raise RuntimeError("upload interrupted")
        metadata = (ExtraArgs or {}).get("Metadata", {})
        self.uploads.append({"key": key, "metadata": metadata})
        self.seed(key, Path(filename).read_bytes(), metadata)

    def put_object(self, Bucket, Key, Body, **_kwargs):
        self.puts.append(Key)
        return {"VersionId": self.seed(Key, bytes(Body))}
