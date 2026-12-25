"""Measures the two main design choices against the obvious alternatives.

python benchmarks/design_choices.py
"""

import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
from common.partition import stable_hash
from coordinator.hash_ring import HashRing
from worker.index import InvertedIndex, tokenize


def key_movement(keys: int = 50_000) -> None:
    names = ["n1", "n2", "n3", "n4"]
    small, large = HashRing(names[:3]), HashRing(names)
    ring = modulo = 0
    for i in range(keys):
        key = f"log-{i}"
        ring += small.owners_of(key)[0] != large.owners_of(key)[0]
        modulo += names[stable_hash(key) % 3] != names[stable_hash(key) % 4]
    print("Keys that move when growing from 3 to 4 nodes")
    print(f"  consistent hashing  {ring / keys:6.1%}")
    print(f"  hash % N            {modulo / keys:6.1%}\n")


def median_ms(function, repeats: int) -> float:
    times = []
    for _ in range(repeats):
        started = time.perf_counter()
        function()
        times.append((time.perf_counter() - started) * 1000)
    return sorted(times)[repeats // 2]


def index_vs_scan(count: int = 100_000) -> None:
    rng = random.Random(1)
    words = [f"word{i}" for i in range(2_000)]
    index = InvertedIndex()
    for i in range(count):
        message = " ".join(rng.choices(words, k=8)) + (" needle" if i % 10_000 == 0 else "")
        doc = {"id": str(i), "timestamp": i, "level": "INFO", "service": "s", "message": message}
        index.add(doc)
    docs = list(index.docs.values())

    def scan(query: str) -> list[dict]:
        wanted = set(tokenize(query))
        return [d for d in docs if wanted <= set(tokenize(d["message"]))][-100:]

    print(f"Median search time over {count:,} logs, one node, newest 100 hits")
    for query in ("needle", "word1", "word1 word2"):
        fast = median_ms(lambda q=query: index.search(q), 200)
        slow = median_ms(lambda q=query: scan(q), 5)
        print(f"  {query:<14} index {fast:8.4f} ms   scan {slow:7.1f} ms   {slow / fast:9,.0f}x")


if __name__ == "__main__":
    key_movement()
    index_vs_scan()
