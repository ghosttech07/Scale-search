import random

from common.partition import PARTITIONS
from worker.index import InvertedIndex, tokenize


def doc(id, message, ts=1.0, level="INFO", service="api"):
    return {"id": id, "timestamp": ts, "level": level, "service": service, "message": message}


def ids(hits):
    return [hit["id"] for hit in hits]


def test_tokenize_splits_punctuation_and_lowercases():
    assert tokenize("DB_Timeout: 10.0.0.1!") == ["db", "timeout", "10", "0", "0", "1"]


def test_and_query_needs_every_word():
    index = InvertedIndex()
    index.add(doc("a", "database timeout"))
    index.add(doc("b", "database ready"))
    assert ids(index.search("DATABASE timeout")) == ["a"]
    assert index.search("database missing") == []


def test_newest_first_even_when_logs_arrive_out_of_order():
    index = InvertedIndex()
    for name, ts in [("mid", 2), ("new", 3), ("old", 1)]:
        index.add(doc(name, "error", ts))
    assert ids(index.search("error")) == ["new", "mid", "old"]
    assert ids(index.search("error", limit=1)) == ["new"]


def test_time_bounds_are_inclusive():
    index = InvertedIndex()
    for ts in range(5):
        index.add(doc(str(ts), "x", ts))
    assert ids(index.search("x", since=1, until=3)) == ["3", "2", "1"]


def test_filters_and_empty_query():
    index = InvertedIndex()
    index.add(doc("a", "boom", 1, "ERROR", "Pay-API"))
    index.add(doc("b", "boom", 2, "INFO", "web"))
    index.add(doc("c", "level:error service:web", 3))
    assert ids(index.search("boom", level="error")) == ["a"]
    assert ids(index.search(service="pay-api")) == ["a"]
    assert ids(index.search(level="error")) == ["a"]  # message text cannot fake a filter
    assert ids(index.search()) == ["c", "b", "a"]


def test_duplicate_id_is_ignored():
    index = InvertedIndex()
    index.add(doc("a", "first"))
    index.add(doc("a", "second"))
    assert len(index) == 1
    assert index.search("second") == []


def test_histogram_counts_only_requested_partitions():
    index = InvertedIndex()
    for i in range(400):
        index.add(doc(f"d{i}", "boom", i % 10, "ERROR" if i % 4 == 0 else "INFO"))
    everything = set(range(PARTITIONS))
    half = set(range(PARTITIONS // 2))
    counts = index.histogram(everything, 0, 10, 5, "boom")
    assert sum(counts["ERROR"]) == 100
    assert [a + b for a, b in zip(counts["ERROR"], counts["INFO"], strict=True)] == [80] * 5
    parts = [index.histogram(p, 0, 10, 5, "boom") for p in (half, everything - half)]
    assert sum(sum(map(sum, part.values())) for part in parts) == 400
    assert index.histogram(everything, 0, 10, 5, "absent") == {}


def test_digests_match_only_for_the_same_logs():
    a, b = InvertedIndex(), InvertedIndex()
    names = [f"d{i}" for i in range(500)]
    for name in names:
        a.add(doc(name, "x"))
    for name in reversed(names[1:]):
        b.add(doc(name, "x"))
    assert a.digests() != b.digests()
    b.add(doc(names[0], "x"))
    assert a.digests() == b.digests()


def test_matches_a_brute_force_scan():
    rng = random.Random(7)
    words = [f"w{i}" for i in range(12)]
    docs = [
        doc(f"{i:04}", " ".join(rng.choices(words, k=4)), rng.randrange(200)) for i in range(1000)
    ]
    index = InvertedIndex()
    for d in docs:
        index.add(d)
    for _ in range(200):
        wanted = set(rng.sample(words, rng.randint(1, 3)))
        since, until = sorted(rng.sample(range(200), 2))
        expected = [
            d
            for d in docs
            if wanted <= set(d["message"].split()) and since <= d["timestamp"] <= until
        ]
        expected.sort(key=lambda d: (d["timestamp"], d["id"]), reverse=True)
        assert index.search(" ".join(wanted), since=since, until=until, limit=20) == expected[:20]
