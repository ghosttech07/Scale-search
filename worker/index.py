"""In-memory inverted index: word -> postings sorted by time."""

import re
from bisect import bisect_left, bisect_right, insort

from common.partition import partition_of, stable_hash

_WORD = re.compile(r"[^\W_]+")
_ALL = ""  # pseudo-term holding every document, used when a query has no keywords
_MAX_ID = "\U0010ffff"


def tokenize(text: str) -> list[str]:
    """Lowercase words and numbers: 'DB_timeout 10.0.0.1' -> db timeout 10 0 0 1."""
    return _WORD.findall(text.lower())


def doc_terms(doc: dict) -> set[str]:
    terms = set(tokenize(f"{doc['message']} {doc['level']} {doc['service']}"))
    # Exact-match filters are ordinary terms with a prefix. tokenize() never
    # emits ':', so a message cannot forge one.
    terms |= {_ALL, f"level:{doc['level'].lower()}", f"service:{doc['service'].lower()}"}
    return terms


class InvertedIndex:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}
        self._postings: dict[str, list[tuple[float, str]]] = {}
        self._partition: dict[str, int] = {}  # doc ID -> partition
        self._members: dict[int, list[str]] = {}  # partition -> doc IDs
        self._xor: dict[int, int] = {}  # partition -> XOR of its ID hashes

    def __len__(self) -> int:
        return len(self.docs)

    def __contains__(self, doc_id: str) -> bool:
        return doc_id in self.docs

    @property
    def term_count(self) -> int:
        return len(self._postings)

    def add(self, doc: dict) -> None:
        """Index a document. Adding the same ID twice is a no-op."""
        if doc["id"] in self.docs:
            return
        self.docs[doc["id"]] = doc
        self._track(doc["id"])
        entry = (doc["timestamp"], doc["id"])
        for term in doc_terms(doc):
            postings = self._postings.setdefault(term, [])
            if not postings or entry > postings[-1]:
                postings.append(entry)  # normal case: logs arrive in time order
            else:
                insort(postings, entry)

    def _track(self, doc_id: str) -> None:
        partition = partition_of(doc_id)
        self._partition[doc_id] = partition
        self._members.setdefault(partition, []).append(doc_id)
        self._xor[partition] = self._xor.get(partition, 0) ^ stable_hash(doc_id)

    def digests(self) -> dict[int, tuple[int, str]]:
        """Per partition, a count and XOR that match another worker's iff the logs do."""
        return {p: (len(ids), f"{self._xor[p]:x}") for p, ids in self._members.items()}

    def partition_ids(self, partition: int) -> list[str]:
        return self._members.get(partition, [])

    @property
    def time_range(self) -> tuple[float, float] | None:
        everything = self._postings.get(_ALL)
        return (everything[0][0], everything[-1][0]) if everything else None

    def search(
        self,
        query: str = "",
        level: str | None = None,
        service: str | None = None,
        since: float | None = None,
        until: float | None = None,
        before: tuple[float, str] | None = None,
        limit: int = 100,
    ) -> list[dict]:
        """Newest-first documents containing every query word and filter.

        `before` is the (timestamp, id) of the last hit of the previous page.
        """
        # Walk the rarest word's postings and binary-search the others, so a rare
        # word makes the whole query cheap. Stop once the page is full.
        rarest, *others = self._lists(query, level, service)
        low, high = _bounds(rarest, since, until)
        if before is not None:
            high = min(high, bisect_left(rarest, before))

        hits: list[dict] = []
        for i in range(high - 1, low - 1, -1):
            if len(hits) >= limit:
                break
            entry = rarest[i]
            if all(_contains(postings, entry) for postings in others):
                hits.append(self.docs[entry[1]])
        return hits

    def histogram(
        self,
        partitions: set[int],
        since: float,
        until: float,
        buckets: int,
        query: str = "",
        level: str | None = None,
        service: str | None = None,
    ) -> dict[str, list[int]]:
        """Matches per time bucket and level, counting only the given partitions."""
        rarest, *others = self._lists(query, level, service)
        low, high = _bounds(rarest, since, until)
        width = (until - since) / buckets
        counts: dict[str, list[int]] = {}
        for entry in rarest[low:high]:
            timestamp, doc_id = entry
            if self._partition[doc_id] not in partitions:
                continue
            if all(_contains(postings, entry) for postings in others):
                row = counts.setdefault(self.docs[doc_id]["level"], [0] * buckets)
                row[min(buckets - 1, int((timestamp - since) / width))] += 1
        return counts

    def _lists(
        self, query: str, level: str | None, service: str | None
    ) -> list[list[tuple[float, str]]]:
        """The postings of every query word and filter, shortest first."""
        terms = set(tokenize(query))
        if level:
            terms.add(f"level:{level.lower()}")
        if service:
            terms.add(f"service:{service.lower()}")
        return sorted((self._postings.get(term, []) for term in terms or {_ALL}), key=len)


def _bounds(
    postings: list[tuple[float, str]], since: float | None, until: float | None
) -> tuple[int, int]:
    low = 0 if since is None else bisect_left(postings, (since,))
    high = len(postings) if until is None else bisect_right(postings, (until, _MAX_ID))
    return low, high


def _contains(postings: list[tuple[float, str]], entry: tuple[float, str]) -> bool:
    i = bisect_left(postings, entry)
    return i < len(postings) and postings[i] == entry
