"""End-to-end tests: real processes, real sockets, real hard kills."""

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).parents[1]
SETTINGS = {"HEARTBEAT_INTERVAL": "0.3", "REPAIR_INTERVAL": "0.3", "REPAIR_GRACE": "2"}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def is_listening(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) == 0


def wait_for(condition, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise AssertionError("timed out")


class LocalCluster:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.ports = {f"worker-{i}": free_port() for i in (1, 2, 3)}
        self.port = free_port()
        self.processes = {}
        self.http = httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=15)

    def copies(self, q):
        return sum(self.worker_count(name, q) for name in self.processes if name in self.ports)

    def total(self, **params):
        response = self.http.get("/histogram", params=params)
        response.raise_for_status()
        return response.json()["total"]

    def _spawn(self, name, module, port, **env):
        self.processes[name] = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", module, "--port", str(port), "--no-access-log"],
            cwd=ROOT,
            env=os.environ | SETTINGS | env,
        )

    def start(self):
        workers = ",".join(f"{n}=http://127.0.0.1:{p}" for n, p in self.ports.items())
        self._spawn("coordinator", "coordinator.main:app", self.port, WORKERS=workers)
        for name in self.ports:
            self.start_worker(name)
        self.wait_up(3)

    def start_worker(self, name):
        self._spawn(
            name,
            "worker.main:app",
            self.ports[name],
            NODE_ID=name,
            DATA_DIR=str(self.data_dir),
            COORDINATOR_URL=f"http://127.0.0.1:{self.port}",
        )

    def kill(self, name):
        process = self.processes.pop(name)
        process.kill()  # SIGKILL / TerminateProcess: no chance to clean up
        process.wait()
        # On Windows a venv's python.exe is a launcher whose child exits a moment later.
        port = self.ports.get(name, self.port)
        wait_for(lambda: not is_listening(port))

    def wait_up(self, count):
        wait_for(lambda: self.http.get("/health").json()["workers_up"] == count)

    def write(self, message, count, **params):
        logs = [{"message": f"{message} item{i}", "level": "error"} for i in range(count)]
        return self.http.post("/logs/batch", json={"logs": logs}, params=params)

    def search(self, q, **params):
        params = {"q": q, "limit": 1000} | params
        response = self.http.get(
            "/search", params={k: v for k, v in params.items() if v is not None}
        )
        response.raise_for_status()
        return response.json()

    def worker_count(self, name, q):
        url = f"http://127.0.0.1:{self.ports[name]}/query"
        return len(httpx.get(url, params={"q": q, "limit": 1000}).json()["hits"])

    def stop(self):
        for name in list(self.processes):
            self.kill(name)
        self.http.close()


@pytest.fixture
def cluster(tmp_path):
    cluster = LocalCluster(tmp_path)
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.stop()


def test_api(cluster):
    created = cluster.http.post(
        "/logs",
        json={"message": "Payment timeout", "service": "pay", "timestamp": "2026-01-02T03:04:05Z"},
    )
    assert created.status_code == 201
    result = cluster.search("timeout payment", service="pay", since="2026-01-02T00:00:00Z")
    assert [hit["id"] for hit in result["hits"]] == created.json()["ids"]
    assert result["complete"]
    assert cluster.search("timeout", until="2026-01-01T00:00:00Z")["count"] == 0

    # Every log is on exactly two workers, and searches do not show duplicates.
    assert cluster.write("replicated", 300).status_code == 201
    assert sum(cluster.worker_count(name, "replicated") for name in cluster.ports) == 600
    found = cluster.search("replicated")
    assert found["count"] == 300
    assert all(len(hit["copies"]) == 2 for hit in found["hits"])
    assert cluster.total(q="replicated", level="error") == 300  # copies are not double counted
    owners = cluster.http.get("/ring").json()
    for hit in found["hits"]:
        assert {owners["nodes"][i] for i in owners["partitions"][hit["partition"]]} == set(
            hit["copies"]
        )
    page = cluster.search("replicated", limit=10)
    assert (page["count"], page["has_more"]) == (10, True)
    assert not cluster.search("replicated", limit=300)["has_more"]

    # Paging visits every log exactly once, even when all share one timestamp.
    same_time = [{"message": f"tied {i}", "timestamp": 1000} for i in range(120)]
    cluster.http.post("/logs/batch", json={"logs": same_time})
    for word, count, pages in [("tied", 120, 3), ("replicated", 300, 6)]:
        paged, page = [], {"next_cursor": None}
        for _ in range(pages):
            page = cluster.search(word, limit=50, cursor=page["next_cursor"])
            paged += [hit["id"] for hit in page["hits"]]
        assert page["next_cursor"] is None
        assert len(paged) == len(set(paged)) == count
    assert cluster.http.get("/search", params={"cursor": "junk"}).status_code == 422

    # A client retry with the same ID does not create a second log.
    for _ in range(2):
        cluster.http.post("/logs", json={"id": "fixed", "message": "retried"})
    assert cluster.search("retried")["count"] == 1

    assert cluster.write("eventual", 20, consistency="one").status_code == 201
    wait_for(lambda: sum(cluster.worker_count(n, "eventual") for n in cluster.ports) == 40)

    assert cluster.http.post("/logs", json={"message": ""}).status_code == 422
    assert cluster.http.post("/logs", json={"message": "x" * 40_000}).status_code == 422
    unknown = {"node_id": "evil", "docs": 0, "terms": 0, "wal_bytes": 0}
    unknown |= {"wal_commits": 0, "corrupt_records": 0}
    assert cluster.http.post("/heartbeat", json=unknown).status_code == 404
    assert cluster.http.get("/").status_code == 200
    assert cluster.http.get("/metrics").json()["query_latency"]["queries"] > 0


def test_failover_and_recovery(cluster):
    assert cluster.write("before", 300).status_code == 201

    cluster.kill("worker-2")
    result = cluster.search("before")  # immediately, before any heartbeat is missed
    assert (result["count"], result["complete"]) == (300, True)

    # Writes made during the outage still get two copies, on the two survivors.
    assert cluster.write("during", 300).status_code == 201
    assert cluster.worker_count("worker-1", "during") == 300
    assert cluster.worker_count("worker-3", "during") == 300

    cluster.start_worker("worker-2")
    cluster.wait_up(3)
    assert cluster.worker_count("worker-2", "before") > 0  # rebuilt from its WAL

    # A different worker can now fail without losing either set.
    cluster.kill("worker-3")
    assert cluster.search("before")["count"] == 300
    assert cluster.search("during")["count"] == 300


def test_lost_disk_is_refilled(cluster):
    assert cluster.write("precious", 400).status_code == 201
    owned = cluster.worker_count("worker-1", "precious")
    cluster.kill("worker-1")
    (cluster.data_dir / "worker-1.wal").unlink()
    cluster.start_worker("worker-1")
    cluster.wait_up(3)
    wait_for(lambda: cluster.worker_count("worker-1", "precious") == owned)
    cluster.kill("worker-2")  # now the refilled worker is needed
    result = cluster.search("precious")
    assert result["count"] == 400
    assert cluster.total(q="precious") == 400


def test_long_outage_restores_two_copies_on_the_survivors(cluster):
    assert cluster.write("precious", 400).status_code == 201
    cluster.kill("worker-3")
    assert cluster.copies("precious") < 800
    wait_for(lambda: cluster.copies("precious") == 800)
    assert cluster.total(q="precious") == 400

    # Logs written during the outage reach the owner when it returns, then all is quiet.
    assert cluster.write("meanwhile", 200).status_code == 201
    cluster.start_worker("worker-3")
    cluster.wait_up(3)
    owned = {hit["id"] for hit in cluster.search("meanwhile")["hits"]}
    wait_for(lambda: cluster.copies("meanwhile") > 2 * len(owned))
    wait_for(lambda: cluster.http.get("/metrics").json()["repair"]["partitions_out_of_sync"] == 0)
    assert cluster.total(q="meanwhile") == 200


def test_dead_worker_is_noticed(cluster):
    cluster.kill("worker-1")
    cluster.wait_up(2)  # noticed without any client request
    events = cluster.http.get("/metrics").json()["events"]
    assert (events[-1]["node"], events[-1]["state"]) == ("worker-1", "DOWN")


def test_hung_worker_delays_only_one_search(cluster):
    assert cluster.write("safe", 50).status_code == 201
    cluster.kill("worker-1")
    with socket.socket() as hung:  # accepts connections but never answers
        hung.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        hung.bind(("127.0.0.1", cluster.ports["worker-1"]))
        hung.listen()
        assert cluster.search("safe")["count"] == 50
        second = cluster.search("safe")
    assert (second["count"], second["complete"]) == (50, True)
    assert second["latency_ms"] < 500


def test_too_few_workers(cluster):
    assert cluster.write("safe", 50).status_code == 201
    cluster.kill("worker-1")
    cluster.kill("worker-2")
    response = cluster.write("risky", 5)
    assert response.status_code == 503
    assert len(response.json()["failed_ids"]) == 5
    assert cluster.write("risky", 5, consistency="one").status_code == 201
    assert cluster.search("safe")["complete"] is False  # says so instead of hiding the gap
    cluster.kill("worker-3")
    assert cluster.http.get("/search").status_code == 503


def test_hard_kill_during_writes_loses_nothing_acknowledged(cluster):
    acknowledged = set()
    for i in range(60):
        if i == 30:
            cluster.kill("worker-1")
        response = cluster.write("stream", 10)
        if response.status_code == 201:
            acknowledged |= set(response.json()["ids"])
    assert len(acknowledged) == 600
    cluster.start_worker("worker-1")
    cluster.wait_up(3)
    cluster.kill("worker-2")
    assert acknowledged <= {hit["id"] for hit in cluster.search("stream")["hits"]}
