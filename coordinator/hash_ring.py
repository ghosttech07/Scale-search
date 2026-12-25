"""Consistent hashing ring with virtual nodes."""

from bisect import bisect_right
from collections.abc import Iterable, Iterator

from common.partition import partition_of, partition_position, stable_hash


class HashRing:
    def __init__(self, nodes: Iterable[str] = (), vnodes: int = 150) -> None:
        self._vnodes = vnodes
        self._ring: list[tuple[int, str]] = []
        self._nodes: set[str] = set()
        self._cache: dict[int, tuple[str, ...]] = {}
        for node in nodes:
            self.add(node)

    def add(self, node: str) -> None:
        if node in self._nodes:
            return
        self._nodes.add(node)
        self._ring.extend((stable_hash(f"{node}#{i}"), node) for i in range(self._vnodes))
        self._ring.sort()
        self._cache.clear()

    def remove(self, node: str) -> None:
        self._nodes.discard(node)
        self._ring = [point for point in self._ring if point[1] != node]
        self._cache.clear()

    def owners(self, partition: int) -> tuple[str, ...]:
        """Every node, in the order this partition prefers them.

        The first is the primary, the second its replica, and the rest are where copies
        go when those are down.
        """
        if partition not in self._cache:
            self._cache[partition] = tuple(self._walk(partition_position(partition)))
        return self._cache[partition]

    def owners_of(self, doc_id: str) -> tuple[str, ...]:
        return self.owners(partition_of(doc_id))

    def _walk(self, position: int) -> Iterator[str]:
        """Distinct nodes clockwise from a position."""
        start = bisect_right(self._ring, (position, "\U0010ffff"))
        seen: set[str] = set()
        for i in range(len(self._ring)):
            node = self._ring[(start + i) % len(self._ring)][1]
            if node not in seen:
                seen.add(node)
                yield node
