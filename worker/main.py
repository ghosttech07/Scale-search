"""Worker node: stores one share of the logs and answers queries over it."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

import aiohttp
from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel, Field

from worker.backup import S3Backup
from worker.store import LogStore
from worker.wal import WALError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("worker")

NODE_ID = os.getenv("NODE_ID", "worker-1")
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
COORDINATOR_URL = os.getenv("COORDINATOR_URL", "")
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2"))
S3_BUCKET = os.getenv("S3_BUCKET", "")
S3_INTERVAL = float(os.getenv("S3_INTERVAL", "3600"))


class Doc(BaseModel):
    id: str
    timestamp: float
    level: str
    service: str
    message: str


class StoreRequest(BaseModel):
    docs: list[Doc]


class FetchRequest(BaseModel):
    ids: list[str]


class HistogramRequest(BaseModel):
    partitions: set[int]
    since: float
    until: float
    buckets: int = Field(ge=1, le=500)
    query: str = ""
    level: str | None = None
    service: str | None = None


def stats(store: LogStore) -> dict:
    return {
        "node_id": NODE_ID,
        "docs": len(store.index),
        "terms": store.index.term_count,
        "wal_bytes": store.wal.size,
        "wal_commits": store.commits,
        "corrupt_records": store.wal.corrupt_records,
    }


async def heartbeat_loop(store: LogStore) -> None:
    timeout = aiohttp.ClientTimeout(HEARTBEAT_INTERVAL)
    async with aiohttp.ClientSession(timeout=timeout, raise_for_status=True) as client:
        while True:
            # A worker that cannot write goes silent so the coordinator routes around it.
            if not store.wal.failed:
                try:
                    async with client.post(f"{COORDINATOR_URL}/heartbeat", json=stats(store)):
                        pass
                except (aiohttp.ClientError, TimeoutError) as exc:
                    log.warning("heartbeat failed: %r", exc)
            await asyncio.sleep(HEARTBEAT_INTERVAL)


async def backup_loop(store: LogStore, backup: S3Backup) -> None:
    uploaded = 0
    while True:
        await asyncio.sleep(S3_INTERVAL)
        size = store.wal.size
        if size == uploaded:
            continue
        try:
            await asyncio.to_thread(backup.upload, store.wal)
            uploaded = size
        except Exception:
            log.exception("S3 backup failed; retrying in %ss", S3_INTERVAL)


@asynccontextmanager
async def lifespan(app: FastAPI):
    path = DATA_DIR / f"{NODE_ID}.wal"
    backup = S3Backup(S3_BUCKET, NODE_ID) if S3_BUCKET else None
    if backup and not path.exists():
        await asyncio.to_thread(backup.restore_latest, path)
    app.state.store = store = LogStore(path)
    log.info("%s ready: replayed %d logs", NODE_ID, len(store.index))

    tasks = [asyncio.create_task(store.commit_loop())]
    if COORDINATOR_URL:
        tasks.append(asyncio.create_task(heartbeat_loop(store)))
    if backup:
        tasks.append(asyncio.create_task(backup_loop(store, backup)))
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    store.wal.close()


app = FastAPI(title="ScaleSearch worker", lifespan=lifespan)


@app.post("/store")
async def store_logs(body: StoreRequest) -> dict:
    try:
        await app.state.store.write([doc.model_dump() for doc in body.docs])
    except WALError as exc:
        raise HTTPException(503, str(exc)) from exc
    return {"stored": len(body.docs)}


@app.get("/query")
async def query_logs(
    q: str = "",
    level: str | None = None,
    service: str | None = None,
    since: float | None = None,
    until: float | None = None,
    before_ts: float | None = None,
    before_id: str = "",
    limit: Annotated[int, Query(ge=1, le=1001)] = 100,
) -> dict:
    before = None if before_ts is None else (before_ts, before_id)
    return {"hits": app.state.store.index.search(q, level, service, since, until, before, limit)}


@app.post("/histogram")
async def histogram(body: HistogramRequest) -> dict:
    # Counting visits every match, so do it in a thread and let searches interleave.
    return await asyncio.to_thread(app.state.store.index.histogram, **body.model_dump())


@app.get("/digests")
async def digests() -> dict:
    return app.state.store.index.digests()


@app.get("/partitions/{partition}")
async def partition_ids(partition: int) -> dict:
    return {"ids": app.state.store.index.partition_ids(partition)}


@app.post("/fetch")
async def fetch(body: FetchRequest) -> dict:
    docs = app.state.store.index.docs
    return {"docs": [docs[doc_id] for doc_id in body.ids if doc_id in docs]}


@app.get("/health")
async def health(response: Response) -> dict:
    store = app.state.store
    if store.wal.failed:
        response.status_code = 503
    status = "failed" if store.wal.failed else "ok"
    return {"status": status, **stats(store), "time_range": store.index.time_range}
