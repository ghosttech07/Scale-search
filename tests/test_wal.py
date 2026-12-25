import asyncio
import os

import pytest

from worker.store import LogStore
from worker.wal import WALError, WriteAheadLog, encode, restore


def doc(id):
    return {"id": id, "timestamp": 1.0, "level": "INFO", "service": "s", "message": f"hello {id}"}


def reopen(path):
    docs = []
    wal = WriteAheadLog(path, docs.append)
    return wal, [d["id"] for d in docs]


@pytest.fixture
def path(tmp_path):
    path = tmp_path / "n.wal"
    wal, _ = reopen(path)
    wal.append([doc("a"), doc("b")])
    wal.close()
    return path


def test_replays_everything(path):
    wal, ids = reopen(path)
    wal.close()
    assert ids == ["a", "b"]


def test_every_possible_torn_write_is_dropped(path):
    intact = path.read_bytes()
    record = encode(doc("c"))
    for cut in range(1, len(record)):
        path.write_bytes(intact + record[:cut])
        wal, ids = reopen(path)
        assert ids == ["a", "b"]
        wal.append([doc("d")])  # the log is still usable afterwards
        wal.close()
        wal, ids = reopen(path)
        wal.close()
        assert ids == ["a", "b", "d"]


def test_corruption_in_the_middle_keeps_later_records(path):
    data = bytearray(path.read_bytes())
    data[15] ^= 1
    path.write_bytes(data)
    wal, ids = reopen(path)
    wal.close()
    assert ids == ["b"]
    assert wal.corrupt_records == 1


def test_failed_fsync_stops_writes(path, monkeypatch):
    wal, _ = reopen(path)

    def broken(fd):
        raise OSError("disk error")

    monkeypatch.setattr(os, "fsync", broken)
    with pytest.raises(WALError):
        wal.append([doc("c")])
    monkeypatch.undo()
    with pytest.raises(WALError):
        wal.append([doc("d")])
    wal.close()


def test_snapshot_round_trip(path, tmp_path):
    wal, _ = reopen(path)
    wal.snapshot(tmp_path / "s.gz")
    wal.close()
    restore(tmp_path / "s.gz", tmp_path / "new" / "n.wal")
    wal, ids = reopen(tmp_path / "new" / "n.wal")
    wal.close()
    assert ids == ["a", "b"]


def test_concurrent_writes_share_fsyncs(tmp_path):
    async def scenario():
        store = LogStore(tmp_path / "g.wal")
        loop = asyncio.create_task(store.commit_loop())
        await asyncio.gather(*(store.write([doc(str(i % 50))]) for i in range(100)))
        loop.cancel()
        store.wal.close()
        return store

    store = asyncio.run(scenario())
    assert store.commits < 10
    wal, ids = reopen(tmp_path / "g.wal")
    wal.close()
    assert sorted(ids) == sorted(map(str, range(50)))  # retried IDs were stored once
