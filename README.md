# ScaleSearch

A small distributed log search engine in Python: a simplified Elasticsearch / CloudWatch
Logs. It replicates logs across worker nodes, searches them by keyword in milliseconds,
keeps answering completely when a worker crashes, and restores
lost copies by itself.

![Dashboard with one worker down and searches still complete](docs/dashboard.jpg)

*worker-2 has been killed and results are still complete. The ring is the cluster's real data
placement: opening a log marks where its ID lands and which workers hold its copies.*

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /logs<br/>GET /search| coord
    subgraph coord [Coordinator]
        ring[Hash ring] ~~~ health[Heartbeat monitor] ~~~ repair[Repair loop] ~~~ anomaly[Anomaly detector]
    end
    coord -->|replicated writes, fan-out reads| w1 & w2 & w3
    subgraph w1 [worker-1]
        i1[Inverted index] ~~~ l1[(WAL)]
    end
    subgraph w2 [worker-2]
        i2[Inverted index] ~~~ l2[(WAL)]
    end
    subgraph w3 [worker-3]
        i3[Inverted index] ~~~ l3[(WAL)]
    end
    w1 & w2 & w3 -.->|heartbeat every 2 s| coord
    w1 & w2 & w3 -.->|optional snapshots| s3[(S3)]
```

**Write:** the coordinator hashes the log ID to one of 1,024 partitions on the ring and sends
it to the next two healthy workers. Each appends it to its write-ahead log, calls `fsync`, indexes it, then
acknowledges. The client gets `201` after both have done so.

**Search:** the coordinator asks every healthy worker for its newest matches, then merges
and de-duplicates them.

**Failure:** a worker is marked DOWN on a failed connection, a timeout, or 3 missed
heartbeats. Reads use the other copy and new writes go to the next healthy node. On
restart, the worker rebuilds its index from its WAL and rejoins.

**Repair:** every 5 seconds the coordinator compares a small checksum of each partition across
its owners and copies any missing logs. That covers a wiped disk, a long outage (over 60 s),
and logs that were written to a stand-in while their owner was down.

## Run it

Needs Docker only.

```bash
docker compose up --build -d
```

Open <http://localhost:8000> for the dashboard or <http://localhost:8000/docs> for the API.

```bash
curl -X POST localhost:8000/logs -H 'content-type: application/json' \
  -d '{"message": "database connection timeout", "level": "ERROR", "service": "checkout"}'

curl 'localhost:8000/search?q=database+timeout&level=ERROR&service=checkout'
```

See failover for yourself: run `docker kill worker-2`, search again, then `docker start worker-2`.
The dashboard's **Send demo logs** button gives you a live stream to search meanwhile.

See self-repair: destroy a worker's disk and watch it refill.

```bash
docker compose rm -sf worker-2 && docker volume rm scalesearch_worker-2 && docker compose up -d
```

## API

| Endpoint | Purpose |
|---|---|
| `POST /logs` | Store one log: `message`, and optionally `level`, `service`, `timestamp`, `id` |
| `POST /logs/batch` | Store up to 5,000: `{"logs": [...]}` |
| `GET /search` | `q` (all words must match), `level`, `service`, `since`, `until`, `limit`, `cursor` |
| `GET /histogram` | Match count by time and level, each log counted once |
| `GET /ring` | Which workers serve each partition |
| `GET /metrics` | Node states, events, repair progress, latency percentiles, anomalies |
| `POST /heartbeat` | Used by workers |

- Writes accept `?consistency=one` to return after the first durable copy and replicate in
  the background. The default, `all`, waits for both.
- A failed write returns `503` with `failed_ids`. Retrying with the same `id` never stores a
  log twice.
- Search responses include `complete`. It is `false` when enough workers are down that
  results could be missing, so a gap is never silent.

## Benchmarks

Median of three runs of 50,000 logs, with every log then read back and verified.

| Workload | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|
| Ingest, batches of 100 | 44,710 logs/s | 30.9 ms | 61.0 ms | 68.2 ms |
| Ingest, one log per request | 1,421 logs/s | 10.8 ms | 16.6 ms | 31.4 ms |
| Search, 1 client | 607 queries/s | 1.6 ms | 2.1 ms | 2.5 ms |
| Search, 16 clients | 1,271 queries/s | 12.0 ms | 15.7 ms | 29.5 ms |

*Conditions: one laptop (Intel i5-13450HX, 16 GB, Windows 11, Docker Desktop) running all
four containers and the load generator. 16 clients for ingest, replication factor 2, both
replicas fsynced. Up to 156,000 logs stored. These are not cloud or multi-machine numbers.*

| Design choice | This project | Naive alternative |
|---|---|---|
| Keys moved when growing from 3 to 4 nodes | 26.8% (consistent hashing) | 74.8% (`hash % N`) |
| Finding a rare word in 100,000 logs, one node | 0.004 ms (inverted index) | 232 ms (scan) |
| Finding two common words together | 0.24 ms | 250 ms |

Refilling a wiped worker (103,967 logs) took about 45 seconds while the cluster stayed online.

```bash
docker compose run --rm bench --logs 50000   # first table
python benchmarks/design_choices.py          # second table
```

**A bottleneck found by measuring.** The first version managed 136 searches/s with 16
clients. Profiling showed the workers were nearly idle and the coordinator was spending its
time in the `httpx` client, which got slower under concurrency. Replacing it with `aiohttp`
made searches roughly ten times faster.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -n auto
```

The cluster tests start real processes and hard-kill them, including during writes, delete a
worker's disk, and check that every acknowledged log is still searchable. The WAL test cuts the last record at
every possible byte. S3 is tested with moto, without an AWS account.

## Design decisions

- **Group commit.** `fsync` is the expensive part of a durable write, so requests arriving
  during one share the next. Nothing is acknowledged early.
- **A checksum on every WAL record.** Recovery drops a half-written tail and skips a damaged
  record in the middle without losing those after it.
- **Postings sorted by `(time, id)`.** Newest-first queries stop when the page is full, and
  the same pair is an exact paging cursor even when logs share a timestamp.
- **Ask every worker, not just the computed owners.** A keyword can be on any node, and it
  keeps results right after failover writes or adding a node, with no data migration.
- **Compare checksums, not logs.** Placing logs by partition gives every log in a partition the
  same owners. A count and an XOR of ID hashes per partition then proves two workers agree
  without sending any log.
- **Count each partition on one worker.** Logs exist twice, so adding up matches from every
  worker would double-count. The response says when a count is not yet exact.
- **Anomaly baseline excludes the current sample,** so a spike cannot hide itself. At 2σ
  roughly 5% of normal traffic is flagged as well; a real alert would use a higher threshold.

## Limits

- **The coordinator is a single point of failure.** It holds no log data, so several could
  run behind a load balancer if they shared health state.
- **Two copies tolerate one loss at a time.** If a second disk is lost before repair finishes,
  the logs that only it held are gone, and `complete` cannot detect that.
- **Extra copies are never deleted.** Logs copied to a stand-in stay there, using disk space.
- **The index must fit in memory,** and the WAL is never compacted. Lucene solves this with
  immutable on-disk segments.
- **No authentication.** Compose therefore listens on `127.0.0.1` only.
- **AND search only:** no ranking, phrases or typo tolerance.

## More

[Product requirements](docs/PRD.md) · [AWS deployment and S3 backups](docs/DEPLOY.md)

Built with Python, FastAPI, Uvicorn, aiohttp, orjson, boto3 and Docker, all free and open source.
