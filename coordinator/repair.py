"""Anti-entropy repair: finds logs with too few copies and copies them.

Each worker keeps a digest (count and XOR of ID hashes) per partition. Owners of a partition
with equal digests hold the same logs, so a healthy cluster is verified without moving any
log data. Only partitions that differ are compared ID by ID.
"""

import asyncio
import logging
from collections import defaultdict

from common.partition import PARTITIONS
from coordinator.cluster import Cluster

log = logging.getLogger("repair")

BATCH = 1000  # logs copied per request
MAX_PARTITIONS_PER_ROUND = 128  # keeps repair from starving client traffic

Digest = tuple[int, int]
EMPTY: Digest = (0, 0)


class Repairer:
    def __init__(self, cluster: Cluster, interval: float = 5.0, grace: float = 60.0) -> None:
        self._cluster = cluster
        self._interval = interval
        # A restart is over in seconds and needs no copying. Only a worker that has been
        # down for longer than this has its share copied to the others.
        self._grace = grace
        self._suspects: set[int] = set()
        # (partition, node) -> digest of a non-owner whose logs the owners already have.
        self._merged: dict[tuple[int, str], Digest] = {}
        self.digests: dict[str, dict[int, Digest]] = {}
        self._confirmed = 0
        self._rounds = 0  # completed since the set of reachable workers last changed
        self.logs_copied = 0

    @property
    def out_of_sync(self) -> int | None:
        """Partitions known to differ; None if not yet checked with the current workers."""
        current = {node.name for node in self._cluster.up_nodes()}
        return self._confirmed if self._rounds >= 2 and current == set(self.digests) else None

    def status(self) -> dict:
        return {"partitions_out_of_sync": self.out_of_sync, "logs_copied": self.logs_copied}

    async def loop(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            try:
                await self.run_once()
            except Exception:
                log.exception("repair round failed")

    async def run_once(self) -> None:
        previous = set(self.digests)
        await self._load_digests()
        self._rounds = self._rounds + 1 if set(self.digests) == previous else 1
        differing = {p for p in range(PARTITIONS) if self._differs(p)}
        # Copies of a write land moments apart, so act only on a partition that differs
        # in two rounds running.
        confirmed = differing & self._suspects
        self._suspects = differing
        self._confirmed = len(confirmed)
        copied = 0
        for partition in sorted(confirmed)[:MAX_PARTITIONS_PER_ROUND]:
            copied += await self._repair(partition)
        if copied:
            self.logs_copied += copied
            log.info("copied %d logs across %d partitions", copied, len(confirmed))

    async def _load_digests(self) -> None:
        nodes = self._cluster.up_nodes()
        replies = await asyncio.gather(*(self._cluster.call(n, "GET", "/digests") for n in nodes))
        self.digests = {
            node.name: {int(p): (count, int(xor, 16)) for p, (count, xor) in reply.items()}
            for node, reply in zip(nodes, replies, strict=True)
            if reply is not None
        }

    def _digest(self, node: str, partition: int) -> Digest:
        return self.digests[node].get(partition, EMPTY)

    def _owners(self, partition: int) -> list[str]:
        """The reachable nodes that should hold this partition."""
        cluster = self._cluster
        present = [
            name
            for name in cluster.ring.owners(partition)
            if name in self.digests or not cluster.down_longer_than(name, self._grace)
        ]
        return [name for name in present[: cluster.replication_factor] if name in self.digests]

    def _differs(self, partition: int) -> bool:
        owners = self._owners(partition)
        if not owners:
            return False
        if len({self._digest(name, partition) for name in owners}) > 1:
            return True
        # Logs written to a stand-in during an outage must reach the real owners.
        return any(
            self._digest(name, partition) not in (EMPTY, self._digest(owners[0], partition))
            and self._merged.get((partition, name)) != self._digest(name, partition)
            for name in self.digests
            if name not in owners
        )

    async def _repair(self, partition: int) -> int:
        cluster = self._cluster
        holders = [name for name in self.digests if self._digest(name, partition) != EMPTY]
        replies = await asyncio.gather(
            *(cluster.call(cluster.nodes[n], "GET", f"/partitions/{partition}") for n in holders)
        )
        if any(reply is None for reply in replies):
            return 0  # a holder went away; the next round starts over
        ids = {name: set(r["ids"]) for name, r in zip(holders, replies, strict=True)}
        source = {doc_id: name for name in holders for doc_id in ids[name]}

        copied = 0
        for owner in (owners := self._owners(partition)):
            wanted: dict[str, list[str]] = defaultdict(list)
            for doc_id in source.keys() - ids.get(owner, set()):
                wanted[source[doc_id]].append(doc_id)
            for name, missing in wanted.items():
                for i in range(0, len(missing), BATCH):
                    batch = missing[i : i + BATCH]
                    if not await self._copy(name, owner, batch):
                        return copied
                    copied += len(batch)
        for name in holders:
            if name not in owners:
                self._merged[partition, name] = self._digest(name, partition)
        return copied

    async def _copy(self, source: str, target: str, ids: list[str]) -> bool:
        cluster = self._cluster
        found = await cluster.call(cluster.nodes[source], "POST", "/fetch", {"ids": ids})
        if found is None:
            return False
        stored = await cluster.call(
            cluster.nodes[target], "POST", "/store", {"docs": found["docs"]}
        )
        return stored is not None

    def counters(self) -> dict[str, list[int]]:
        """Give each partition to one live worker, so a count sees every log once.

        Prefers the worker with the most logs, which is the complete one during a repair.
        """
        assigned: dict[str, list[int]] = defaultdict(list)
        for partition in range(PARTITIONS):
            live = [n for n in self._cluster.ring.owners(partition) if self._cluster.nodes[n].up]
            if live:
                best = max(live, key=lambda n: self.digests.get(n, {}).get(partition, EMPTY)[0])
                assigned[best].append(partition)
        return assigned
