# ScaleSearch: Product Requirements

## 1. Problem
An application running on many servers produces logs on many disks. When something
breaks, engineers need one place to ask "show me every `timeout` in `checkout`",
and it has to keep working while machines are failing, since that is when logs
matter most.

## 2. Product
A small distributed log search engine: a simplified Elasticsearch / CloudWatch Logs.
Clients send logs over HTTP; the system replicates, indexes and searches them, and
survives the crash of any one storage node.

**Users:** a backend engineer debugging an incident; an operator watching the cluster.

## 3. Goals and acceptance criteria

| # | Requirement | Accepted when |
|---|---|---|
| R1 | Ingest single logs and batches | `POST /logs`, `POST /logs/batch` return IDs |
| R2 | Two copies of every log | Default write succeeds only after 2 workers have fsynced it |
| R3 | Keyword search with AND, level, service and time filters | Results are correct, de-duplicated, newest first |
| R4 | No acknowledged log lost in a process crash | Hard-kill a worker, restart it, every acknowledged log is searchable |
| R5 | Torn writes do not corrupt the log | A half-written final record is detected by checksum and dropped |
| R6 | Survive one worker failure | With 1 of 3 workers dead, searches are complete and writes still make 2 copies |
| R7 | Automatic failure detection | Worker is DOWN after 3 missed heartbeats (6 s), UP again by itself |
| R8 | Minimal key movement | Adding a 4th node moves about 1/4 of keys, not about 3/4 as with modulo |
| R9 | Latency anomaly detection | Queries beyond 2 standard deviations appear in `/metrics` |
| R10 | Cold backup | Compressed WAL snapshots go to S3 and can be restored (optional, off by default) |
| R11 | One-command start | `docker compose up --build` starts 1 coordinator and 3 workers |
| R12 | Self-repair | Wipe a worker's disk: every log is back to 2 copies without intervention |
| R13 | Log explorer | Search, timeline, live tail and copy placement in one page, on desktop and phone |
| R14 | Measured performance | Load test of 10,000+ logs reports logs/sec and p95/p99 |

## 4. Non-goals
Authentication, relevance ranking, phrase or fuzzy search, log deletion/retention, and
multiple coordinators. Each is discussed under "Limits" in the README.

## 5. Key decisions

| Decision | Alternatives | Why |
|---|---|---|
| Wait for both replicas by default; `?consistency=one` per request | Always async | Losing acknowledged logs is the worst failure; callers may opt into speed |
| If a replica is down, write to the next healthy node on the ring | Fail the write; keep one copy | Keeps two copies during an outage |
| Search asks every healthy worker, merges and de-duplicates by ID | Ask only computed owners | A keyword can be on any node; also stays correct after failover writes or ring changes |
| Group commit: concurrent writes share one fsync | One fsync per request | fsync dominates write cost; durability is unchanged |
| Postings sorted by time | Unsorted sets | Newest-first queries stop as soon as the page is full |
| Place logs by partition (1,024 arcs of the ring) | Place each log ID separately | Owners can be compared by one checksum per partition, which makes repair cheap |
| Workers push heartbeats | Coordinator polls | One small request per worker; no polling fan-out |

## 6. Stack (all free and open source)
Python 3.12, FastAPI, Uvicorn, aiohttp, orjson, pytest, moto, Ruff, Docker Compose.
The dashboard is plain HTML, CSS and JavaScript with no libraries. S3 is the only paid-service
integration: it is optional, and tests use moto instead of a real AWS account.

## 7. Milestones
1. Single worker survives a kill. 2. Coordinator, ring and replication.
3. Failover and anomaly detection. 4. Benchmark, documentation, deployment guide.
