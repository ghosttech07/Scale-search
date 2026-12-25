"""Combines the WAL and the index, and batches concurrent writes into one fsync."""

import asyncio
from pathlib import Path

from worker.index import InvertedIndex
from worker.wal import WriteAheadLog

MAX_GROUP = 256  # requests sharing one fsync


class LogStore:
    def __init__(self, path: Path) -> None:
        self.index = InvertedIndex()
        self.wal = WriteAheadLog(path, self.index.add)
        self.commits = 0
        self._queue: asyncio.Queue[tuple[list[dict], asyncio.Future]] = asyncio.Queue()

    async def write(self, docs: list[dict]) -> None:
        """Return once docs are durable and searchable. Known IDs are ignored."""
        done = asyncio.get_running_loop().create_future()
        self._queue.put_nowait((docs, done))
        await done

    async def commit_loop(self) -> None:
        """Group commit: requests that arrive during an fsync share the next one."""
        while True:
            group = [await self._queue.get()]
            while len(group) < MAX_GROUP and not self._queue.empty():
                group.append(self._queue.get_nowait())

            new: dict[str, dict] = {}
            for docs, _ in group:
                for doc in docs:
                    if doc["id"] not in self.index:
                        new.setdefault(doc["id"], doc)
            error = None
            try:
                if new:
                    # fsync blocks, so run it off the event loop to keep queries moving.
                    await asyncio.to_thread(self.wal.append, list(new.values()))
                    self.commits += 1
                    # Index after the fsync: a search never shows a log a crash could lose.
                    for doc in new.values():
                        self.index.add(doc)
            except Exception as exc:
                error = exc
            for _, done in group:
                if done.done():
                    continue  # the client disconnected
                if error:
                    done.set_exception(error)
                else:
                    done.set_result(None)
