import asyncio
from collections import Counter

from coordinator.anomaly import LatencyAnomalyDetector, percentile
from coordinator.cluster import Cluster
from coordinator.hash_ring import HashRing

KEYS = [f"log-{i}" for i in range(20_000)]


def owners(ring, n=1):
    return {key: ring.owners_of(key)[:n] for key in KEYS}


def test_replicas_are_distinct_and_stable():
    first = owners(HashRing(["a", "b", "c"]), 2)
    assert all(len(set(pair)) == 2 for pair in first.values())
    assert first == owners(HashRing(["c", "a", "b"]), 2)


def test_keys_are_spread_evenly():
    counts = Counter(node for (node,) in owners(HashRing(["a", "b", "c"])).values())
    assert all(0.8 < count / (len(KEYS) / 3) < 1.2 for count in counts.values())


def test_adding_a_node_only_moves_keys_to_it():
    ring = HashRing(["a", "b", "c"])
    before = owners(ring)
    ring.add("d")
    after = owners(ring)
    moved = [key for key in KEYS if before[key] != after[key]]
    assert all(after[key] == ("d",) for key in moved)
    assert 0.18 < len(moved) / len(KEYS) < 0.32
    ring.remove("d")
    assert owners(ring) == before


def test_empty_ring():
    assert HashRing().owners_of("x") == ()


def test_detector_flags_a_spike_but_not_normal_traffic():
    detector = LatencyAnomalyDetector()
    assert not any(detector.observe(10 + i % 3) for i in range(100))
    assert detector.observe(80)
    assert detector.recent[-1]["z_score"] > 2


def test_detector_waits_for_enough_samples():
    detector = LatencyAnomalyDetector(min_samples=30)
    assert not any(detector.observe(x) for x in [1.0] * 29 + [500.0])


def test_detector_ignores_jitter_on_a_steady_system():
    detector = LatencyAnomalyDetector()
    for _ in range(50):
        detector.observe(5.0)
    assert not detector.observe(5.3)


def test_percentile_nearest_rank():
    assert percentile(list(range(1, 101)), 95) == 95
    assert percentile([7], 99) == 7


def test_three_missed_heartbeats_mark_a_worker_down():
    async def scenario():
        cluster = Cluster({"a": "http://a"}, heartbeat_interval=2, missed_limit=3)
        node = cluster.nodes["a"]
        states = []
        for silence in (5.9, 6.1):
            cluster.heartbeat("a", {})
            node.last_seen -= silence
            cluster.expire_silent_nodes()
            states.append(node.up)
        cluster.heartbeat("a", {})
        states.append(node.up)
        await cluster.close()
        return states

    assert asyncio.run(scenario()) == [True, False, True]
