"""Optional cold backups of the WAL to Amazon S3."""

import logging
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from worker.wal import WriteAheadLog, restore

log = logging.getLogger(__name__)


class S3Backup:
    def __init__(self, bucket: str, node_id: str) -> None:
        import boto3  # imported here so workers without S3 never load it

        # Credentials come from the standard AWS chain (an IAM role on EC2).
        self._s3 = boto3.client("s3")
        self._bucket = bucket
        self._prefix = f"wal/{node_id}/"

    def upload(self, wal: WriteAheadLog) -> str:
        key = f"{self._prefix}{datetime.now(UTC):%Y%m%dT%H%M%S%fZ}.wal.gz"
        with tempfile.TemporaryDirectory() as tmp:
            snapshot = Path(tmp) / "snapshot.wal.gz"
            wal.snapshot(snapshot)
            self._s3.upload_file(str(snapshot), self._bucket, key)
        log.info("uploaded s3://%s/%s", self._bucket, key)
        return key

    def restore_latest(self, path: Path) -> str | None:
        """Download this node's newest snapshot to `path`; None if there is none."""
        pages = self._s3.get_paginator("list_objects_v2").paginate(
            Bucket=self._bucket, Prefix=self._prefix
        )
        # Keys end in a fixed-width UTC timestamp, so the greatest key is the newest.
        key = max((o["Key"] for page in pages for o in page.get("Contents", [])), default=None)
        if key is None:
            return None
        with tempfile.TemporaryDirectory() as tmp:
            snapshot = Path(tmp) / "snapshot.wal.gz"
            self._s3.download_file(self._bucket, key, str(snapshot))
            restore(snapshot, path)
        log.info("restored s3://%s/%s", self._bucket, key)
        return key
