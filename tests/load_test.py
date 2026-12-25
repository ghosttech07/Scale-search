"""Load test: ingest logs, verify them, then measure search latency.

    python tests/load_test.py --logs 20000

Needs a running cluster. Every run tags its logs, so it can be repeated safely.
"""

import argparse
import asyncio
import random
import sys
import time
import uuid
from pathlib import Path

import aiohttp

sys.path.insert(0, str(Path(__file__).parents[1]))
from coordinator.anomaly import percentile

SERVICES = ["checkout", "payments", "search", "auth", "inventory"]
EVENTS = [
    ("INFO", "request completed status 200"),
    ("INFO", "user session refreshed"),
    ("WARN", "slow query on orders table"),
    ("ERROR", "database connection timeout"),
    ("ERROR", "payment gateway returned status 502"),
]
QUERIES = [
    {"q": "timeout"},
    {"q": "database timeout"},
    {"q": "status 502", "service": "payments"},
    {"q": "slow orders", "level": "WARN"},
    {"q": "session", "service": "auth"},
]


def make_log(run: str, n: int) -> dict:
    level, text = random.choice(EVENTS)
    return {
        "message": f"{text} user{n % 1000} took {random.randint(1, 900)} ms {run}",
        "level": level,
        "service": random.choice(SERVICES),
    }


async def call(http: aiohttp.ClientSession, method: str, path: str, **kwargs) -> dict:
    async with http.request(method, path, **kwargs) as response:
        return await response.json()


async def timed_requests(requests, concurrency: int) -> tuple[list[float], float]:
    """Run request callables with a fixed number of clients: (latencies in ms, seconds)."""
    pending = iter(requests)
    latencies: list[float] = []

    async def client_loop() -> None:
        for request in pending:
            started = time.perf_counter()
            await request()
            latencies.append((time.perf_counter() - started) * 1000)

    started = time.perf_counter()
    await asyncio.gather(*(client_loop() for _ in range(concurrency)))
    return latencies, time.perf_counter() - started


def report(name: str, latencies: list[float], seconds: float, items: int, unit: str) -> None:
    ordered = sorted(latencies)
    p50, p95, p99 = (percentile(ordered, p) for p in (50, 95, 99))
    print(
        f"{name:<24}{items / seconds:>9,.0f} {unit:<10}"
        f"p50 {p50:7.1f} ms   p95 {p95:7.1f} ms   p99 {p99:7.1f} ms"
    )


async def main(args: argparse.Namespace) -> None:
    timeout = aiohttp.ClientTimeout(30)
    async with aiohttp.ClientSession(args.url, timeout=timeout, raise_for_status=True) as http:
        health = await call(http, "GET", "/health")
        print(
            f"{health['workers_up']}/{health['workers']} workers up, {args.concurrency} clients\n"
        )

        run = f"run{uuid.uuid4().hex[:12]}"
        logs = [make_log(run, n) for n in range(args.logs)]
        batches = [logs[i : i + args.batch] for i in range(0, len(logs), args.batch)]
        result = await timed_requests(
            [lambda b=b: call(http, "POST", "/logs/batch", json={"logs": b}) for b in batches],
            args.concurrency,
        )
        report(f"ingest, batches of {args.batch}", *result, len(logs), "logs/s")

        singles = [make_log("single", n) for n in range(args.singles)]
        result = await timed_requests(
            [lambda s=s: call(http, "POST", "/logs", json=s) for s in singles], args.concurrency
        )
        report("ingest, one per request", *result, len(singles), "logs/s")

        # Page back through the run to prove every acknowledged log is searchable.
        found: set[str] = set()
        params = {"q": run, "limit": 1000}
        while True:
            page = await call(http, "GET", "/search", params=params)
            found |= {hit["id"] for hit in page["hits"]}
            if not page["has_more"]:
                break
            params["cursor"] = page["next_cursor"]
        print(f"{'verified searchable':<24}{len(found):>9,} of {len(logs):,}")

        for clients in (1, args.concurrency):
            requests = [
                lambda q=q: call(http, "GET", "/search", params=q | {"limit": 20})
                for q in random.choices(QUERIES, k=args.queries)
            ]
            result = await timed_requests(requests, clients)
            report(f"search, {clients} client(s)", *result, args.queries, "queries/s")
        if len(found) != len(logs):
            sys.exit("FAILED: some acknowledged logs were not found")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ScaleSearch load test")
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--logs", type=int, default=20_000)
    parser.add_argument("--batch", type=int, default=100)
    parser.add_argument("--singles", type=int, default=2_000)
    parser.add_argument("--queries", type=int, default=2_000)
    parser.add_argument("--concurrency", type=int, default=16)
    asyncio.run(main(parser.parse_args()))
