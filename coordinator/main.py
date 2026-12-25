"""Coordinator: the only service clients talk to."""

import asyncio
import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AwareDatetime, BaseModel, Field, NaiveDatetime

from common.partition import PARTITIONS, partition_of
from coordinator.anomaly import LatencyAnomalyDetector
from coordinator.cluster import Cluster, NoWorkersError
from coordinator.repair import Repairer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

STATIC = Path(__file__).with_name("static")
Consistency = Literal["all", "one"]
Timestamp = AwareDatetime | NaiveDatetime


def parse_workers(spec: str) -> dict[str, str]:
    """'worker-1=http://worker-1:8001,...' -> {name: url}"""
    pairs = (item.strip().split("=", 1) for item in spec.split(",") if item.strip())
    return {name: url.rstrip("/") for name, url in pairs}


def to_epoch(value: datetime | None) -> float | None:
    """Unix seconds. Times without a zone are taken as UTC."""
    if value is None:
        return None
    return (value if value.tzinfo else value.replace(tzinfo=UTC)).timestamp()


def parse_cursor(cursor: str | None) -> dict:
    """A cursor is '<timestamp>:<id>' of the last hit on the previous page."""
    if cursor is None:
        return {}
    timestamp, _, doc_id = cursor.partition(":")
    try:
        return {"before_ts": float(timestamp), "before_id": doc_id}
    except ValueError:
        raise HTTPException(422, "Invalid cursor") from None


class LogIn(BaseModel):
    message: str = Field(min_length=1, max_length=32_768)
    level: str = Field("INFO", min_length=1, max_length=32)
    service: str = Field("default", min_length=1, max_length=128)
    timestamp: Timestamp | None = None
    # Clients that retry should send their own ID: storing the same ID twice is a no-op.
    id: str | None = Field(None, min_length=1, max_length=128)

    def to_doc(self) -> dict:
        return {
            "id": self.id or uuid.uuid4().hex,
            "timestamp": time.time() if self.timestamp is None else to_epoch(self.timestamp),
            "level": self.level.upper(),
            "service": self.service,
            "message": self.message,
        }


class Batch(BaseModel):
    logs: list[LogIn] = Field(min_length=1, max_length=5000)


class Heartbeat(BaseModel):
    node_id: str
    docs: int
    terms: int
    wal_bytes: int
    wal_commits: int
    corrupt_records: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.cluster = cluster = Cluster(
        parse_workers(os.getenv("WORKERS", "worker-1=http://localhost:8001")),
        replication_factor=int(os.getenv("REPLICATION_FACTOR", "2")),
        heartbeat_interval=float(os.getenv("HEARTBEAT_INTERVAL", "2")),
    )
    app.state.detector = LatencyAnomalyDetector()
    app.state.repairer = repairer = Repairer(
        cluster,
        interval=float(os.getenv("REPAIR_INTERVAL", "5")),
        grace=float(os.getenv("REPAIR_GRACE", "60")),
    )
    tasks = [asyncio.create_task(cluster.monitor_loop()), asyncio.create_task(repairer.loop())]
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await cluster.close()


app = FastAPI(title="ScaleSearch", lifespan=lifespan)


async def _ingest(logs: list[LogIn], consistency: str) -> dict | JSONResponse:
    docs = [entry.to_doc() for entry in logs]
    failed = await app.state.cluster.write(docs, consistency)
    ids = [doc["id"] for doc in docs]
    if failed:
        return JSONResponse(
            {
                "detail": "Not enough healthy workers. Retry failed logs with these IDs.",
                "ids": ids,
                "failed_ids": failed,
            },
            status_code=503,
        )
    return {"accepted": len(ids), "ids": ids}


@app.post("/logs", status_code=201)
async def ingest_one(entry: LogIn, consistency: Consistency = "all"):
    return await _ingest([entry], consistency)


@app.post("/logs/batch", status_code=201)
async def ingest_batch(batch: Batch, consistency: Consistency = "all"):
    return await _ingest(batch.logs, consistency)


@app.get("/search")
async def search(
    q: Annotated[str, Query(max_length=1000, description="Words that must all match")] = "",
    level: str | None = None,
    service: str | None = None,
    since: Timestamp | None = None,
    until: Timestamp | None = None,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page")] = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> dict:
    started = time.perf_counter()
    params = {
        "q": q,
        "level": level,
        "service": service,
        "since": to_epoch(since),
        "until": to_epoch(until),
        **parse_cursor(cursor),
    }
    try:
        result = await app.state.cluster.search(params, limit)
    except NoWorkersError:
        raise HTTPException(503, "No healthy workers") from None
    latency_ms = (time.perf_counter() - started) * 1000
    last = result.hits[-1] if result.has_more else None
    anomalous = app.state.detector.observe(latency_ms)
    return {
        "hits": [hit | {"partition": partition_of(hit["id"])} for hit in result.hits],
        "count": len(result.hits),
        "has_more": result.has_more,
        "next_cursor": f"{last['timestamp']!r}:{last['id']}" if last else None,
        "complete": result.complete,
        "nodes": result.nodes,
        "latency_ms": round(latency_ms, 2),
        "latency_anomaly": anomalous,
    }


@app.get("/histogram")
async def histogram(
    q: Annotated[str, Query(max_length=1000)] = "",
    level: str | None = None,
    service: str | None = None,
    since: Timestamp | None = None,
    until: Timestamp | None = None,
    buckets: Annotated[int, Query(ge=1, le=500)] = 60,
) -> dict:
    """How many logs match, by time and level. Defaults to the whole stored time range."""
    cluster, repairer = app.state.cluster, app.state.repairer
    start, end = to_epoch(since), to_epoch(until)
    if start is None or end is None:
        now = time.time()
        oldest, newest = await cluster.time_range() or (now - 3600, now)
        # At least a second wide, so that a single log still gets a bucket.
        start = min(oldest, (end or now) - 1) if start is None else start
        end = max(newest, start + 1) if end is None else end
    if end <= start:
        raise HTTPException(422, "until must be after since")
    request = {"query": q, "level": level, "service": service}
    request |= {"since": start, "until": end, "buckets": buckets}
    levels = await cluster.histogram(request, repairer.counters())
    if levels is None:
        raise HTTPException(503, "A worker did not answer; try again")
    return {
        "since": start,
        "until": end,
        "levels": levels,
        "total": sum(map(sum, levels.values())),
        # Until every copy agrees, a log may be missing from the worker that counts it.
        "exact": repairer.out_of_sync == 0 and len(cluster.up_nodes()) == len(cluster.nodes),
    }


@app.get("/ring")
async def ring() -> dict:
    """The workers now serving each partition: primary first, then replicas."""
    cluster = app.state.cluster
    names = list(cluster.nodes)
    return {
        "nodes": names,
        "partitions": [
            [names.index(n) for n in cluster.ring.owners(p) if cluster.nodes[n].up][
                : cluster.replication_factor
            ]
            for p in range(PARTITIONS)
        ],
    }


@app.post("/heartbeat", status_code=204)
async def heartbeat(beat: Heartbeat) -> None:
    if beat.node_id not in app.state.cluster.nodes:
        raise HTTPException(404, f"Unknown worker {beat.node_id!r}; add it to WORKERS")
    app.state.cluster.heartbeat(beat.node_id, beat.model_dump(exclude={"node_id"}))


@app.get("/metrics")
async def metrics() -> dict:
    cluster = app.state.cluster
    return {
        "nodes": cluster.status(),
        "events": list(cluster.events),
        "writes": {
            "logs_accepted": cluster.logs_accepted,
            "under_replicated": cluster.under_replicated,
        },
        "replication_factor": cluster.replication_factor,
        "repair": app.state.repairer.status(),
        "query_latency": app.state.detector.summary(),
    }


@app.get("/health")
async def health() -> dict:
    nodes = app.state.cluster.nodes.values()
    return {"status": "ok", "workers_up": sum(n.up for n in nodes), "workers": len(nodes)}


# Last, so that it does not hide the API routes above.
app.mount("/", StaticFiles(directory=STATIC, html=True), name="dashboard")
