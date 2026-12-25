"""Append-only write-ahead log.

One record per line: 8 hex digits of CRC32, a space, the JSON document, newline.
The checksum is how recovery tells a complete record from one cut off by a crash.
"""

import gzip
import logging
import os
import shutil
import zlib
from collections.abc import Callable
from pathlib import Path

import orjson

log = logging.getLogger(__name__)


class WALError(RuntimeError):
    """The log can no longer promise durability, so it refuses writes."""


def encode(doc: dict) -> bytes:
    payload = orjson.dumps(doc)
    return b"%08x %b\n" % (zlib.crc32(payload), payload)


def decode(line: bytes) -> dict | None:
    """Return the document, or None if the line is incomplete or damaged."""
    if len(line) < 11 or not line.endswith(b"\n") or line[8:9] != b" ":
        return None
    payload = line[9:-1]
    if line[:8] != b"%08x" % zlib.crc32(payload):
        return None
    return orjson.loads(payload)


class WriteAheadLog:
    def __init__(self, path: Path, apply: Callable[[dict], None]) -> None:
        """Open the log, passing every surviving record to `apply`."""
        self.path = path
        self.failed = False
        self.corrupt_records = 0
        path.parent.mkdir(parents=True, exist_ok=True)
        self.size = self._recover(apply)
        self._file = open(path, "ab")  # noqa: SIM115 - stays open for appends
        _fsync_dir(path.parent)

    def _recover(self, apply: Callable[[dict], None]) -> int:
        if not self.path.exists():
            return 0
        offset = good_end = bad_since_good = 0
        with open(self.path, "rb") as f:
            for line in f:
                offset += len(line)
                doc = decode(line)
                if doc is None:
                    bad_since_good += 1
                    continue
                apply(doc)
                # Damage followed by a good record is disk corruption, not a torn
                # write. Skip it and keep the records after it.
                self.corrupt_records += bad_since_good
                bad_since_good = 0
                good_end = offset
        if self.corrupt_records:
            log.error("WAL %s: skipped %d corrupt records", self.path, self.corrupt_records)
        if good_end < offset:
            log.warning("WAL %s: dropping %d-byte torn tail", self.path, offset - good_end)
            with open(self.path, "r+b") as f:
                f.truncate(good_end)
                os.fsync(f.fileno())
        return good_end

    def append(self, docs: list[dict]) -> None:
        """Write docs and return only once they are on disk."""
        if self.failed:
            raise WALError("WAL failed earlier; restart the worker")
        data = b"".join(map(encode, docs))
        try:
            self._file.write(data)
            self._file.flush()
            os.fsync(self._file.fileno())
        except OSError as exc:
            # After a failed fsync the kernel may have dropped the dirty pages, so
            # retrying could report success for lost data. Stop accepting writes.
            self.failed = True
            raise WALError(f"WAL write failed: {exc}") from exc
        self.size += len(data)

    def snapshot(self, destination: Path) -> None:
        """Gzip the durable part of the log. Safe while appends continue."""
        remaining = self.size
        with open(self.path, "rb") as src, gzip.open(destination, "wb", compresslevel=6) as dst:
            while remaining and (chunk := src.read(min(1 << 20, remaining))):
                dst.write(chunk)
                remaining -= len(chunk)

    def close(self) -> None:
        self._file.close()


def restore(snapshot: Path, path: Path) -> None:
    """Unpack a snapshot into place atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".restoring")
    with gzip.open(snapshot, "rb") as src, open(partial, "wb") as dst:
        shutil.copyfileobj(src, dst)
        dst.flush()
        os.fsync(dst.fileno())
    os.replace(partial, path)


def _fsync_dir(directory: Path) -> None:
    """Make the file's directory entry durable (not supported on Windows)."""
    if os.name == "nt":
        return
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
