"""Maps log IDs to partitions. Coordinator and workers must agree on this.

The hash ring is cut into equal arcs called partitions. Every log in a partition has the
same owners, so two workers can be compared one partition at a time instead of log by log.
"""

import hashlib

PARTITION_BITS = 10
PARTITIONS = 1 << PARTITION_BITS
_SHIFT = 64 - PARTITION_BITS


def stable_hash(key: str) -> int:
    """64-bit hash. Python's hash() is randomised per process, so it cannot be used."""
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest())


def partition_of(doc_id: str) -> int:
    return stable_hash(doc_id) >> _SHIFT


def partition_position(partition: int) -> int:
    """Where the partition's arc starts on the ring."""
    return partition << _SHIFT
