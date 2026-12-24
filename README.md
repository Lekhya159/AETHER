# AETHER — Distributed Event Processing Platform

A Python-based event-processing platform that separates ingestion from persistence using **gRPC, Kafka, partition-aware workers, PostgreSQL sharding, and Redis**.

## Results at a glance

**30-minute sustained workload · Windows 11 · 16 logical CPUs · 23.7 GB RAM**

| Metric | Recorded result |
|---|---:|
| Events accepted and processed | **8,257,300** |
| Sustained accepted throughput | **4,586.91 events/s** |
| Reported event error rate | **0%** |
| Rejected / failed requests | **0 / 0** |
| Drain time after workload | **37.12 s** |
| Maximum sampled Kafka group-lag estimate | **6,571** |
| Final sampled Kafka group-lag estimate | **0** |
| Weighted mean ingestion-to-storage delay | **171.17 ms** |
| Per-shard p99 ingestion-to-storage delay | **580.05 ms / 609.59 ms** |

The soak ran for **1,800.19 seconds** with client concurrency 8 and batches of 100. Lag values are committed-offset estimates sampled from worker Prometheus metrics. Per-shard p99 values are reported separately, not pooled.

**Five-minute run**

| Metric | Recorded result |
|---|---:|
| Duration | **300.16 s** |
| Events accepted and processed | **1,334,800** |
| Accepted throughput | **4,446.32 events/s** |
| Reported event error rate | **0%** |
| Rejected / failed requests | **0 / 0** |
| Drain time | **0.92 s** |
| Weighted mean ingestion-to-storage delay | **154.89 ms** |
| Per-shard p99 delay | **187.29 ms / 188.41 ms** |

These are recorded results from the committed benchmark artifacts, not performance guarantees or production SLAs.

## Concurrency results

The full-system benchmark used 120-second phases and a client batch size of 100.

| Client concurrency | Accepted throughput | Event error rate | Failed requests | Result |
|---:|---:|---:|---:|---|
| 8 | 4,482.28 events/s | 0% | 0 | Pass |
| 16 | 4,482.89 events/s | 0% | 0 | Pass |
| 32 | 4,491.19 events/s | 0% | 0 | Pass |
| 64 | 4,421.93 events/s | **84.109%** | **28,385** | **Failed stress phase** |

At concurrency 64, the gateway process reached **98.30% of one logical CPU core**. Gateway saturation is a plausible bottleneck; the benchmark does not prove it is the only cause.

**Overall full-suite status: FAILED.** The saved `results/full_suite/summary.json` records `overall_passed: false` because the concurrency-64 phase did not meet the zero-error pass criterion. The 30-minute soak phase itself completed with zero reported event errors.

## Fault-injection evidence

The committed `results/faults.jsonl` contains measurements for seven scenarios.

| Scenario | Recorded outcome |
|---|---|
| Worker crash | 3,000 accepted / 3,000 stored; **0 lost**; 14.36 s detection; 0.27 s recovery |
| Ingestion outage | 500 accepted / 500 stored; **0 lost** |
| Duplicate delivery | 3,000 deliveries; 1,000 stored; **2,000 duplicate deliveries skipped**; 0 lost |
| Overload | 10,807 accepted / stored; one HTTP 429 response; **0 lost** |
| 200 ms database latency | 2,000 accepted / stored; **0 lost**; 10.27 s recovery; 194.8 events/s during recovery |
| Kafka restart | **0 lost**; 2.36 s detection; 0.27 s recovery |
| Database outage | 1,000 accepted / stored; **0 lost**; 1.58 s detection; 0.53 s recovery |

These are saved local experiment records. They do not demonstrate independent physical replication, production availability, or recovery under every possible failure mode. The full-suite JSON also contains an incomplete worker-restart reassignment record; the separate seven-scenario fault log is the source for the table above.

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|HTTP + API key| G[FastAPI Gateway]
    G -->|gRPC| I[Python Ingestion]
    I -->|keyed events| K[(Kafka)]
    K -->|consumer group| W[Processing Workers]
    W -->|shard routing| P0[(PostgreSQL shard 0)]
    W -->|shard routing| P1[(PostgreSQL shard 1)]
    W -->|generation updates| R[(Redis)]
    G -->|HTTP| Q[Query Service]
    Q --> R
    Q --> P0
    Q --> P1
    U[Local HTML/CSS Dashboard] --> G
```

### Event lifecycle

1. The FastAPI gateway authenticates the API key, checks the Redis-backed rate limit, validates the request, and forwards events over gRPC.
2. The Python ingestion service validates the internal token and event envelope, enforces an in-flight limit, and publishes keyed records to Kafka.
3. An event is acknowledged to the API caller after Kafka acknowledges the publish. Database persistence is asynchronous.
4. Processing workers validate records, group them by shard, batch PostgreSQL inserts, update cache-generation keys, and commit Kafka offsets after records are stored or dead-lettered.
5. The query service reads from Redis where possible, otherwise queries one or both PostgreSQL shards and merges results.

## Implementation

| Component | Verified implementation |
|---|---|
| API | FastAPI + Uvicorn |
| Internal ingestion | Python gRPC (`grpc.aio`) |
| Event broker | Kafka-compatible broker via `aiokafka` |
| Storage | PostgreSQL via `asyncpg` |
| Default shard layout | 2 logical databases on one PostgreSQL server |
| Cache / rate limiting | Redis |
| Partition routing | FNV-1a → 64 virtual partitions → configured shard |
| Observability | Prometheus metrics, request IDs, optional OpenTelemetry |
| Tests | pytest |
| Local dashboard | Server-rendered HTML and CSS |

The repository is Python-based. It does **not** contain Go/franz-go, Docker/Compose or Kubernetes deployment files, C++ components, or a JavaScript frontend. `scripts/stack.py` launches local Python processes; PostgreSQL, Kafka, and Redis must be provided separately.

## Engineering details

- **At-least-once delivery:** Kafka records may be redelivered. The worker commits offsets after storage or dead-letter publication; this is not exactly-once processing.
- **Idempotent writes:** `event_id` is the PostgreSQL primary key on each shard, with `ON CONFLICT DO NOTHING`.
- **Stable retry routing:** keep both `event_id` and `partition_key` unchanged on retries. Reusing an ID with a different key can route it to another shard.
- **Dead-letter handling:** invalid envelopes and non-recoverable bad rows are published to `events.dlq`.
- **Backpressure and resilience:** bounded in-flight publishing, worker semaphores, exponential backoff with jitter, and circuit breakers.
- **Query behavior:** shard-aware reads, scatter-gather merging, keyset pagination, aggregations, and Redis cache-aside with generation-based invalidation.
- **Security:** writer, reader, and admin API-key roles; an internal token for service-to-service calls.

## API

Base URL: `http://127.0.0.1:8080`  
Swagger UI: `http://127.0.0.1:8080/docs`

Send an `X-API-Key` header. Credentials belong in local `.env`, never in Git.

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/v1/events` | Submit one event |
| POST | `/v1/events/batch` | Submit up to 500 events |
| GET | `/v1/events` | Filter and page through events |
| GET | `/v1/events/{event_id}` | Retrieve an event |
| GET | `/v1/events/{event_id}/status` | Check stored / dead-lettered / unknown status |
| GET | `/v1/stats/aggregate` | Aggregate by event type, minute, hour, or day |
| GET | `/readyz` | Gateway readiness |

The API returns `202` after broker acknowledgement, not after database persistence. The default request payload limit is 64 KiB; batch size is limited to 500 events.

## Validation

- **GitHub Actions:** the most recent completed CI run before this README refresh passed **31 unit tests** on Ubuntu / Python 3.13.18. [View that run](https://github.com/Lekhya159/AETHER/actions/runs/51536041032). A workflow was triggered for the current documentation commit; its status should be checked separately.
- **Integration and fault test code:** present under `tests/integration/` and `tests/fault_injection/`; these require a running local stack and, for broker/database outage cases, configured stop/start commands.
- **Benchmark status:** the full-system report is **not an overall pass** because of the concurrency-64 failure shown above.

## Run locally

### Requirements

- Python 3.11+
- PostgreSQL 14+
- Kafka-compatible broker at the configured `KAFKA_BROKERS`
- Redis at the configured `REDIS_URL`

The bootstrap script creates the virtual environment, installs Python dependencies, and provisions PostgreSQL roles, shard databases, tables, and indexes. It does not install or start PostgreSQL, Kafka, or Redis.

### Windows PowerShell

```powershell
git clone https://github.com/Lekhya159/AETHER.git
cd AETHER

python scripts\bootstrap.py
# First run creates .env and exits.
# Set POSTGRES_ADMIN_DSN in .env, then run bootstrap again.
python scripts\bootstrap.py

.\.venv\Scripts\python.exe scripts\stack.py up
.\.venv\Scripts\python.exe scripts\stack.py status
```

Start the dashboard in a second terminal:

```powershell
.\.venv\Scripts\python.exe frontend\app.py
```

Open `http://127.0.0.1:8090`. Stop the services with:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py down
```

**Dashboard security:** the dashboard has no login and binds to localhost. Do not expose it to a network.

## Reproduce the measurements

```powershell
# Unit suite; no external services required
.\.venv\Scripts\python.exe scripts\run_tests.py unit

# Requires the local stack
.\.venv\Scripts\python.exe scripts\run_tests.py integration
.\.venv\Scripts\python.exe scripts\run_tests.py fault

# Sustained workload
.\.venv\Scripts\python.exe benchmarks\sustained.py --duration 300 --concurrency 8 --batch 100

# Full system run: includes a controlled worker kill and a 30-minute soak
.\.venv\Scripts\python.exe benchmarks\full_suite.py
```

The full benchmark intentionally stops `processing-1` during its worker-failure phase and restarts it. Run it only against a development stack where that interruption is acceptable. It takes about 40 minutes by default and returns a non-zero exit code if a measured phase fails.

## Repository map

| Path | Purpose |
|---|---|
| `services/api_gateway/` | API keys, roles, rate limiting, routing |
| `services/ingestion/` | gRPC validation and Kafka publishing |
| `services/processing/` | Kafka consumers, batching, retries, DLQ, offset commits |
| `services/storage/` | FNV-1a shard routing and PostgreSQL writes |
| `services/query/` | Shard queries, pagination, aggregation, Redis cache |
| `shared/` | Schemas, config, resilience, logging, observability |
| `frontend/` | Local dashboard and simulator |
| `benchmarks/` | Load, sustained, comparison, index, query, full-suite runners |
| `tests/` | Unit, integration, and fault-injection tests |
| `results/` | Saved JSON / JSONL measurement artifacts |
| `docs/` | Architecture, design decisions, experiment notes |

## Limits and trade-offs

- The default two PostgreSQL shard databases are on one server; they are not independent failure domains.
- Kafka topics are created with replication factor 1 in the current worker setup.
- No physical database/broker replication, TLS, external load balancer, or dynamic service discovery is implemented.
- There is one API gateway process by default.
- If Redis is down, the gateway rate limiter fails open and query reads bypass the cache. Cache invalidation failures can leave stale data until TTL expiry.
- Concurrency 64 failed with an 84.109% event error rate in the recorded test.
- Measurements are specific to the saved host, configuration, and workload; they do not establish production readiness.

## Evidence

- [Five-minute and sustained benchmark records](results/sustained.jsonl)
- [Full-system summary](results/full_suite/summary.json)
- [Fault-injection measurements](results/faults.jsonl)
- [Load/query/index benchmark records](results/bench.jsonl)
- [Kafka lag samples](results/full_suite/kafka_lag_samples.jsonl)
- [Architecture overview](docs/architecture/overview.md)
- [Design decisions](docs/design_decisions/decisions.md)
- [Experiment details](docs/experiments/README.md)

---

**AETHER — asynchronous ingestion, partitioned processing, sharded persistence, and measured failure behavior.**
