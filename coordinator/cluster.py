"""Worker membership, replicated writes and fan-out search."""

import asyncio
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from itertools import islice

import aiohttp
import orjson

from coordinator.hash_ring import HashRing

log = logging.getLogger("coordinator")


class NoWorkersError(RuntimeError):
    """No worker could answer."""


@dataclass
class Node:
    name: str
    url: str
    up: bool = False  # DOWN until the first heartbeat arrives
    last_seen: float | None = None
    stats: dict = field(default_factory=dict)


@dataclass
class SearchResult:
    hits: list[dict]
    has_more: bool
    complete: bool
    nodes: list[str]


class Cluster:
    def __init__(
        self,
        workers: dict[str, str],
        replication_factor: int = 2,
        heartbeat_interval: float = 2.0,
        missed_limit: int = 3,
        write_timeout: float = 10.0,
        query_timeout: float = 2.0,
    ) -> None:
        self.nodes = {name: Node(name, url) for name, url in workers.items()}
        self.ring = HashRing(workers)
        self.replication_factor = replication_factor
        self.down_after = heartbeat_interval * missed_limit
        self._started = time.monotonic()
        self.events: deque[dict] = deque(maxlen=50)
        self.logs_accepted = 0
        self.under_replicated = 0
        self._write_timeout = aiohttp.ClientTimeout(write_timeout, sock_connect=1)
        self._query_timeout = aiohttp.ClientTimeout(query_timeout, sock_connect=1)
        # Drop idle connections before Uvicorn does (5 s), so that a request is never
        # sent on a connection the worker is closing.
        self._client = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=300, keepalive_timeout=4)
        )
        self._background: set[asyncio.Task] = set()

    async def close(self) -> None:
        await asyncio.gather(*self._background, return_exceptions=True)
        await self._client.close()

    # --- membership ---------------------------------------------------------

    def heartbeat(self, name: str, stats: dict) -> None:
        node = self.nodes[name]
        node.last_seen = time.monotonic()
        node.stats = stats
        self._set_up(node, True, "heartbeat received")

    async def monitor_loop(self) -> None:
        while True:
            self.expire_silent_nodes()
            await asyncio.sleep(0.5)

    def expire_silent_nodes(self) -> None:
        now = time.monotonic()
        for node in self.nodes.values():
            if node.up and now - node.last_seen > self.down_after:
                self._set_up(node, False, f"no heartbeat for {self.down_after:g}s")

    def _set_up(self, node: Node, up: bool, reason: str) -> None:
        if node.up == up:
            return
        node.up = up
        state = "UP" if up else "DOWN"
        log.warning("%s is %s: %s", node.name, state, reason)
        self.events.append({"at": time.time(), "node": node.name, "state": state, "reason": reason})

    def up_nodes(self) -> list[Node]:
        return [node for node in self.nodes.values() if node.up]

    def down_longer_than(self, name: str, seconds: float) -> bool:
        node = self.nodes[name]
        return not node.up and time.monotonic() - (node.last_seen or self._started) > seconds

    async def call(
        self,
        node: Node,
        method: str,
        path: str,
        body: dict | None = None,
        params: dict | None = None,
        limits: aiohttp.ClientTimeout | None = None,
    ) -> dict | None:
        """Call a worker; None means it failed."""
        try:
            async with self._client.request(
                method,
                node.url + path,
                data=None if body is None else orjson.dumps(body),
                headers={"content-type": "application/json"},
                params=params,
                timeout=limits or self._write_timeout,
            ) as response:
                response.raise_for_status()
                return orjson.loads(await response.read())
        except (aiohttp.ClientConnectorError, TimeoutError) as exc:
            # Do not make every request wait on this node until three heartbeats are
            # missed. If it is alive after all, its next heartbeat brings it back.
            timed_out = isinstance(exc, TimeoutError)
            self._set_up(node, False, "request timed out" if timed_out else "cannot connect")
            log.warning("%s unreachable: %r", node.name, exc)
        except (aiohttp.ClientError, orjson.JSONDecodeError) as exc:
            log.warning("%s failed %s: %r", node.name, path, exc)
        return None

    # --- writes -------------------------------------------------------------

    async def write(self, docs: list[dict], consistency: str = "all") -> list[str]:
        """Replicate docs; return the IDs that missed the requested consistency.

        "all" waits for every replica. "one" returns once each doc is durable on
        one worker and finishes replicating in the background.
        """
        acks = {doc["id"]: 0 for doc in docs}
        one_each = asyncio.Event()
        task = asyncio.create_task(self._replicate(docs, acks, one_each))
        # Holding the task here also lets replication finish if the client disconnects.
        self._background.add(task)
        task.add_done_callback(self._background.discard)

        needed = self.replication_factor
        if consistency == "one":
            needed = 1
            first = asyncio.create_task(one_each.wait())
            await asyncio.wait({task, first}, return_when=asyncio.FIRST_COMPLETED)
            first.cancel()
        else:
            await asyncio.shield(task)
        failed = [doc_id for doc_id, count in acks.items() if count < needed]
        self.logs_accepted += len(acks) - len(failed)
        return failed

    async def _replicate(
        self, docs: list[dict], acks: dict[str, int], one_each: asyncio.Event
    ) -> None:
        """Send each doc to the next untried healthy nodes until it has enough copies."""
        tried: dict[str, set[str]] = defaultdict(set)
        pending = docs
        while pending:
            batches: dict[str, list[dict]] = defaultdict(list)
            for doc in pending:
                doc_id = doc["id"]
                candidates = (
                    name
                    for name in self.ring.owners_of(doc_id)
                    if self.nodes[name].up and name not in tried[doc_id]
                )
                for name in islice(candidates, self.replication_factor - acks[doc_id]):
                    tried[doc_id].add(name)
                    batches[name].append(doc)
            if not batches:
                break  # no healthy nodes left to try

            async def send(name: str, batch: list[dict]) -> None:
                stored = await self.call(
                    self.nodes[name],
                    "POST",
                    "/store",
                    {"docs": batch},
                )
                if stored is not None:
                    for doc in batch:
                        acks[doc["id"]] += 1
                    if all(acks.values()):
                        one_each.set()

            await asyncio.gather(*(send(name, batch) for name, batch in batches.items()))
            pending = [doc for doc in pending if acks[doc["id"]] < self.replication_factor]
        self.under_replicated += sum(0 < n < self.replication_factor for n in acks.values())

    # --- reads --------------------------------------------------------------

    async def search(self, params: dict, limit: int) -> SearchResult:
        """Ask every healthy worker, then merge, de-duplicate and sort."""
        nodes = self.up_nodes()
        # One extra hit reveals whether there is another page.
        params = {k: v for k, v in params.items() if v is not None} | {"limit": limit + 1}
        replies = await asyncio.gather(
            *(
                self.call(n, "GET", "/query", params=params, limits=self._query_timeout)
                for n in nodes
            )
        )
        answered = [node.name for node, reply in zip(nodes, replies, strict=True) if reply]
        if not answered:
            raise NoWorkersError
        unique: dict[str, dict] = {}
        for node, reply in zip(nodes, replies, strict=True):
            for hit in reply["hits"] if reply else ():
                # Every node sorts the same way, so each holder of a hit returns it and
                # this ends up listing all of its reachable copies.
                unique.setdefault(hit["id"], hit | {"copies": []})["copies"].append(node.name)
        hits = sorted(unique.values(), key=lambda h: (h["timestamp"], h["id"]), reverse=True)
        return SearchResult(
            hits=hits[:limit],
            has_more=len(hits) > limit,
            # Every log has RF copies, so fewer than RF silent nodes cannot hide one.
            complete=len(self.nodes) - len(answered) < self.replication_factor,
            nodes=answered,
        )

    async def time_range(self) -> tuple[float, float] | None:
        """The oldest and newest stored timestamps, asked fresh rather than from heartbeats."""
        replies = await asyncio.gather(
            *(self.call(n, "GET", "/health", limits=self._query_timeout) for n in self.up_nodes())
        )
        ranges = [r["time_range"] for r in replies if r and r["time_range"]]
        return (min(r[0] for r in ranges), max(r[1] for r in ranges)) if ranges else None

    async def histogram(self, request: dict, counters: dict[str, list[int]]) -> dict | None:
        """Matches per time bucket and level; None if a worker did not answer."""
        replies = await asyncio.gather(
            *(
                self.call(self.nodes[name], "POST", "/histogram", request | {"partitions": parts})
                for name, parts in counters.items()
            )
        )
        if not replies or any(reply is None for reply in replies):
            return None
        totals: dict[str, list[int]] = {}
        for reply in replies:
            for level, counts in reply.items():
                previous = totals.get(level, [0] * len(counts))
                totals[level] = [a + b for a, b in zip(previous, counts, strict=True)]
        return totals

    def status(self) -> list[dict]:
        now = time.monotonic()
        return [
            {
                "name": node.name,
                "state": "UP" if node.up else "DOWN",
                "last_heartbeat_s": None
                if node.last_seen is None
                else round(now - node.last_seen, 1),
                **node.stats,
            }
            for node in self.nodes.values()
        ]
