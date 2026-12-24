# AETHER — Distributed Event Processing Platform

AETHER is a Python-based distributed event-processing system built around asynchronous ingestion, Kafka-backed buffering, partition-aware workers, PostgreSQL sharding, and Redis-backed query caching. It is designed as a practical implementation of distributed-systems concepts—with benchmark scripts, fault-injection scenarios, service metrics, and a local dashboard.

**Design focus:** accept events at the edge, decouple ingestion from persistence with Kafka, process records asynchronously, and make retries safe through stable event identifiers and idempotent database inserts.

## Architecture

```mermaid
flowchart LR
    C[Clients] -->|HTTP + API key| G[FastAPI Gateway]
    G -->|gRPC + internal token| I[Python Ingestion]
    I -->|keyed events| K[(Kafka)]
    K -->|consumer group| W[Processing Workers]
    W -->|FNV-1a shard routing| P0[(PostgreSQL shard 0)]
    W -->|FNV-1a shard routing| P1[(PostgreSQL shard 1)]
    W -->|cache generation updates| R[(Redis)]
    G -->|HTTP| Q[Query Service]
    Q --> R
    Q --> P0
    Q --> P1
    U[Local HTML/CSS Dashboard] --> G
```

### Write path

1. The API gateway authenticates the caller, applies a Redis-backed rate limit, validates the request, and forwards the event batch over gRPC.
2. The ingestion service validates the internal token and event envelope, reserves bounded in-flight capacity, and publishes keyed records to Kafka.
3. The API reports an event as accepted after the broker acknowledges its publish. Persistence happens asynchronously in the processing workers.
4. Workers validate records, group them by PostgreSQL shard, insert them in batches, update cache generations, and commit Kafka offsets after records are stored or dead-lettered.

### Read path

1. The gateway forwards authorized reads to the query service.
2. The query service checks Redis and falls back to PostgreSQL on a cache miss or cache outage.
3. A `partition_key` filter can be routed to one shard. Other reads fan out across the configured shards and merge the results.
4. List queries support keyset pagination; aggregate queries support event-type and time-bucket grouping.

## Verified technology stack

| Area | Implementation in this repository |
|---|---|
| Language | Python 3.11+ |
| HTTP services | FastAPI + Uvicorn |
| Internal ingestion RPC | Python gRPC (`grpc.aio`) |
| Event streaming | Kafka-compatible broker via `aiokafka` |
| Database | PostgreSQL via `asyncpg` |
| Default data layout | Two logical PostgreSQL shard databases |
| Cache and rate limiter | Redis |
| Metrics | Prometheus client and `/metrics` endpoints |
| Tracing | OpenTelemetry; OTLP export when configured |
| Validation and tests | Pydantic, pytest, httpx |

The ingestion and worker code is Python (`aiokafka`), not Go/franz-go. The repository does not contain a Docker/Compose deployment, Kubernetes manifests, C++ implementation, or JavaScript frontend. `scripts/stack.py` launches local Python service processes; PostgreSQL, Kafka, and Redis are external prerequisites.

## Core engineering features

- **Asynchronous ingestion:** HTTP clients submit single events or batches; the gateway communicates with the ingestion service over gRPC.
- **Broker-backed decoupling:** Kafka buffers events between ingestion and persistence workers.
- **Partition-aware processing:** Kafka records are keyed; workers consume as a group and distribute database writes by deterministic shard routing.
- **PostgreSQL sharding:** FNV-1a hashing maps a key to one of 64 virtual partitions, then maps the virtual partition to a configured shard.
- **Idempotent inserts:** `INSERT ... ON CONFLICT (event_id) DO NOTHING` avoids duplicate rows on redelivery within the target shard.
- **At-least-once processing:** offsets are committed after storage or dead-letter publication; this is not an exactly-once system.
- **Dead-letter handling:** invalid envelopes and non-recoverable bad rows are sent to the `events.dlq` topic.
- **Backpressure and retries:** bounded in-flight events, worker concurrency limits, exponential backoff with jitter, and circuit breakers.
- **Query caching:** Redis cache-aside reads with generation-based invalidation after writes.
- **Read coordination:** scatter-gather queries, shard-aware reads, merged results, filters, keyset pagination, and aggregates.
- **Security controls:** writer, reader, and admin API-key roles plus an internal token for service-to-service gRPC/HTTP calls.
- **Observability:** service health endpoints, Prometheus counters/gauges/histograms, request IDs, and optional OpenTelemetry tracing.
- **Local operations UI:** a server-rendered HTML/CSS live view, traffic simulator, service controls, event trace view, flowcharts, and event browser.

## Default local configuration

The committed `.env.example` configures one gateway, one ingestion process, two processing workers, one query process, six Kafka partitions, and two PostgreSQL shard databases. The example shard DSNs point to two databases on the same PostgreSQL server; they are logical shards, not independent failure domains.

| Component | Default endpoint / setting |
|---|---|
| API gateway | `127.0.0.1:8080` |
| Local dashboard | `127.0.0.1:8090` |
| Query service | `127.0.0.1:8101` |
| gRPC ingestion | `127.0.0.1:55051` |
| Kafka broker | `127.0.0.1:9092` |
| Redis | `127.0.0.1:6379` |
| PostgreSQL | `127.0.0.1:5432` |
| Kafka partitions | `6` |
| Processing replicas | `2` |
| Worker concurrency / batch size | `8` / `200` |

## HTTP API

Base URL: `http://127.0.0.1:8080`

Interactive API documentation: `http://127.0.0.1:8080/docs`

Send an `X-API-Key` header. The `.env` file contains separate writer, reader, and admin credentials; do not publish those values.

| Method | Endpoint | Permission | Purpose |
|---|---|---|---|
| `POST` | `/v1/events` | writer, admin | Submit one event |
| `POST` | `/v1/events/batch` | writer, admin | Submit a batch (up to 500 events) |
| `GET` | `/v1/events` | reader, admin | Filter and page through stored events |
| `GET` | `/v1/events/{event_id}` | reader, admin | Retrieve an event |
| `GET` | `/v1/events/{event_id}/status` | reader, admin | Check `stored`, `dead_lettered`, or `unknown` status |
| `GET` | `/v1/stats/aggregate` | reader, admin | Aggregate by event type, minute, hour, or day |
| `GET` | `/readyz` | public readiness probe | Check gateway readiness |

Example request:

```json
{
  "event_type": "order.created",
  "source": "shop",
  "partition_key": "customer-42",
  "payload": { "total": 10 }
}
```

`event_id` is generated when omitted. The gateway returns `202` with accepted and rejected event IDs after the ingestion service receives broker acknowledgements. A `202` does **not** mean the worker has already persisted the event. For a retry, reuse the same `event_id` and keep the same `partition_key` so the event follows the same shard route.

Request limits in `.env.example` include a 500-event batch maximum, a 64 KiB payload limit, a default rate limit of 6,000 requests per minute, and a 5,000-event in-flight ingestion bound. These values are configurable.

## Data and delivery semantics

| Concern | Current behavior |
|---|---|
| Delivery | At-least-once; Kafka records can be redelivered |
| Database duplicate handling | `event_id` primary key plus `ON CONFLICT DO NOTHING` on each shard |
| Shard routing | FNV-1a → 64 virtual partitions → modulo configured shard count |
| Kafka partitioning | Kafka independently hashes the record key |
| Ordering | No global or cross-shard ordering guarantee |
| Read-after-write | Eventual; visible after a worker persists it |
| Cache | Redis cache-aside; worker increments generation keys after writes |
| Partial reads | Optional `allow_partial`; unavailable shards are reported |

**Important idempotency edge case:** the primary key is enforced independently by each PostgreSQL shard. Reusing an `event_id` with a different `partition_key` can route the retry to another shard. Keep both identifiers stable across retries.

## Benchmark results in the repository

The figures below are taken from the committed JSON/JSONL artifacts under `results/`. They describe recorded runs on one Windows 11 host with 16 logical CPUs and approximately 23.7 GB RAM. They are workload-specific measurements, not service-level objectives or guarantees for other hardware.

### Five-minute sustained run

One saved 300-second run (`results/sustained.jsonl`, timestamp `2026-12-23T22:40:36Z`) records:

| Metric | Recorded value |
|---|---:|
| Accepted and subsequently processed events | **1,334,800** |
| Accepted throughput | **4,446.32 events/s** |
| Rejected requests | `0` |
| Failed requests | `0` |
| Reported event error rate | **0%** |
| Time to drain after load | `0.92 s` |
| Weighted mean ingestion-to-storage delay | `154.89 ms**` |
| Per-shard p99 processing delay | `187.29 ms` / `188.41 ms` |

**This is the recorded processing delay from event ingestion to database storage, not the API request latency.

### Thirty-minute soak run

The saved 1,800.19-second run in `results/full_suite/summary.json` records:

| Metric | Recorded value |
|---|---:|
| Accepted and subsequently processed events | **8,257,300** |
| Accepted throughput | **4,586.91 events/s** |
| Rejected requests | `0` |
| Failed requests | `0` |
| Reported event error rate | **0%** |
| Time to drain after load | `37.12 s` |
| Maximum observed Kafka consumer-group lag estimate | `6,571` |
| Final sampled lag estimate | `0` |
| Weighted mean ingestion-to-storage delay | `171.17 ms` |
| Per-shard p99 processing delay | `580.05 ms` / `609.59 ms` |

Kafka lag is sampled from processing-worker Prometheus gauges and represents committed-offset lag estimates. The two shard p99 values are reported separately, not pooled.

### Concurrency stress results

The saved full-suite run used 120-second scaling phases with a client batch size of 100:

| Client concurrency | Accepted throughput | Event error rate | Failed requests |
|---:|---:|---:|---:|
| 8 | 4,482.28 events/s | 0% | 0 |
| 16 | 4,482.89 events/s | 0% | 0 |
| 32 | 4,491.19 events/s | 0% | 0 |
| 64 | 4,421.93 events/s | **84.109%** | **28,385** |

The concurrency-64 phase is a **failed stress result**, not a successful scaling point. The benchmark recorded gateway CPU at 98.3% of one logical core during that phase. Gateway saturation is a plausible bottleneck, but the benchmark does not conclusively establish root cause.

**Overall benchmark status:** `results/full_suite/summary.json` sets `overall_passed` to `false`. The suite's pass condition requires zero event errors in every scaling/soak phase; the concurrency-64 phase violates that condition. The 30-minute soak phase itself completed with zero recorded event errors.

## Tests and validation status

The GitHub Actions workflow (`.github/workflows/ci.yml`) runs the unit suite with `python -m pytest tests/unit`. The latest verified main-branch CI run available during this README update completed successfully: **31 unit tests passed** on Ubuntu with Python 3.13.18. [View the workflow run](https://github.com/Lekhya159/AETHER/actions/runs/51535596083).

The repository also contains integration tests and fault-injection tests. These require a running local stack; the fault tests that stop Kafka or PostgreSQL additionally require the corresponding `KAFKA_STOP_CMD` / `KAFKA_START_CMD` or `POSTGRES_STOP_CMD` / `POSTGRES_START_CMD` settings. They are not part of the current GitHub Actions unit job, so this README does not claim a 46-test CI pass.

There is a documentation mismatch to resolve separately: `PROJECT_STATUS.md` and `docs/experiments/README.md` still contain placeholder statements that no runtime tests or benchmark results exist, while the current repository contains a successful unit CI run and saved benchmark artifacts. The full-suite artifact itself is explicitly marked failed, as described above.

## Run locally

### Prerequisites

- Python 3.11 or newer.
- PostgreSQL 14 or newer.
- A Kafka-compatible broker at the configured `KAFKA_BROKERS` address.
- Redis at the configured `REDIS_URL` address.
- On Windows, use PowerShell. Linux/macOS can use `.venv/bin/python` instead of `.venv/Scripts/python.exe`.

PostgreSQL, Kafka, and Redis are external services. The bootstrap script installs Python dependencies and provisions PostgreSQL roles, databases, tables, and indexes; it does not install or start the database, broker, or cache. The stack runner starts local Python services only.

### 1. Clone

```powershell
git clone https://github.com/Lekhya159/AETHER.git
cd AETHER
```

### 2. Create the environment and provision PostgreSQL

```powershell
python scripts\bootstrap.py
```

The first run creates `.env` with generated application credentials and exits. Set the PostgreSQL administrator connection in `POSTGRES_ADMIN_DSN`, make sure PostgreSQL is running, and run the bootstrap command again:

```powershell
python scripts\bootstrap.py
```

The second run creates `.venv` if needed, installs `requirements.txt`, and provisions the configured shard databases and schema. Keep `.env` private; only `.env.example` belongs in Git.

### 3. Start external infrastructure and the services

Start PostgreSQL, Kafka, and Redis using your local installation. Then start the AETHER processes:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py up
.\.venv\Scripts\python.exe scripts\stack.py status
```

Start the local dashboard in a second terminal:

```powershell
.\.venv\Scripts\python.exe frontend\app.py
```

Open `http://127.0.0.1:8090`. Stop the services with:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py down
```

### Dashboard security note

The dashboard has no login and is deliberately bound to `127.0.0.1`. Keep it local; do not expose it to a network.

## Tests

```powershell
# Unit tests; no external services required
.\.venv\Scripts\python.exe scripts\run_tests.py unit

# Requires the AETHER stack to be running
.\.venv\Scripts\python.exe scripts\run_tests.py integration
.\.venv\Scripts\python.exe scripts\run_tests.py fault

# Run all three groups
.\.venv\Scripts\python.exe scripts\run_tests.py all
```

Integration and fault tests skip when required infrastructure is unavailable. Broker and database outage scenarios also need stop/start commands configured in `.env`.

## Benchmarks

`benchmarks/bench.py` provides load, configuration comparison, query/cache, and index experiments:

```powershell
.\.venv\Scripts\python.exe benchmarks\bench.py load --events 100 1000 10000 100000
.\.venv\Scripts\python.exe benchmarks\bench.py compare --setting PROCESSING_REPLICAS --values 1 2
.\.venv\Scripts\python.exe benchmarks\bench.py compare --setting WORKER_CONCURRENCY --values 1 8
.\.venv\Scripts\python.exe benchmarks\bench.py compare --setting KAFKA_PARTITIONS --values 1 6 12
.\.venv\Scripts\python.exe benchmarks\bench.py compare --setting WORKER_BATCH_SIZE --values 1 50 500
.\.venv\Scripts\python.exe benchmarks\bench.py query
.\.venv\Scripts\python.exe benchmarks\bench.py index
```

`compare` stops and restarts the local stack while changing the selected setting. Run it only when that interruption is acceptable.

Run a bounded-memory sustained workload:

```powershell
.\.venv\Scripts\python.exe benchmarks\sustained.py --duration 300 --concurrency 8 --batch 100
```

Run the full system benchmark:

```powershell
.\.venv\Scripts\python.exe benchmarks\full_suite.py
```

The full suite takes roughly 40 minutes by default, including a 30-minute soak. It intentionally kills `processing-1` during a controlled worker-failure phase and restarts it afterward. Run it only against a development stack where that interruption is acceptable. The suite exits non-zero when any measured phase violates its pass criteria.

## Monitoring

Prometheus targets are configured in `monitoring/prometheus/prometheus.yml` (scrape interval: 5 seconds). Start Prometheus with:

```powershell
prometheus --config.file=monitoring/prometheus/prometheus.yml
```

To export traces, set `OTEL_EXPORTER_OTLP_ENDPOINT` to an OTLP gRPC collector endpoint before starting the services. Without that environment variable, tracing export remains disabled.

## Repository map

| Path | Responsibility |
|---|---|
| `services/api_gateway/` | API keys, role permissions, rate limiting, routing, gRPC/HTTP clients |
| `services/ingestion/` | gRPC ingestion, event validation, bounded in-flight publishing to Kafka |
| `services/processing/` | Kafka consumer workers, batching, retries, dead-letter handling, offset commits |
| `services/storage/` | FNV-1a virtual-partition routing and idempotent PostgreSQL inserts |
| `services/query/` | Shard-aware scatter-gather queries, pagination, aggregation, Redis cache |
| `shared/schemas/` | Pydantic models, event envelope, gRPC protocol and generated stubs |
| `shared/resilience/` | Exponential backoff and circuit breaker |
| `shared/observability/` | Prometheus instrumentation, request IDs, optional OpenTelemetry tracing |
| `frontend/` | Local HTML/CSS dashboard, traffic simulator, flowcharts, event explorer |
| `benchmarks/` | Load, sustained, comparison, query, index, and full-suite runners |
| `tests/` | Unit, integration, and fault-injection test code |
| `results/` | Saved benchmark and fault-injection JSON/JSONL artifacts |
| `scripts/` | Bootstrap, PostgreSQL setup, local process orchestration, test runner |
| `docs/` | Architecture, design decisions, and experiment notes |

## Known limitations

- **No exactly-once guarantee:** delivery is at-least-once; idempotent inserts reduce duplicate persistence on a stable shard route.
- **No physical replication:** the default two PostgreSQL databases are on one server, and Kafka topics are created with replication factor 1.
- **No automatic service discovery:** process replicas and URLs are built from static environment configuration.
- **Single gateway:** there is no second gateway instance or external load balancer.
- **No TLS:** services are intended for local development and bind to loopback addresses.
- **Redis fail-open behavior:** if Redis is unavailable, the gateway rate limiter allows requests; query reads bypass cache and dead-letter status lookup depends on Redis.
- **Cache invalidation can fail:** stale query results may remain reachable until the configured TTL expires.
- **Concurrency-64 stress failed:** the recorded run had an 84.109% event error rate. Do not infer that higher concurrency is supported from the successful lower-concurrency phases.
- **Benchmark artifacts are environment-specific:** the saved measurements do not establish production readiness or an SLA.

## Further reading and recorded evidence

- [Architecture overview](docs/architecture/overview.md)
- [Architecture flowcharts](docs/architecture/flowcharts.md)
- [Design decisions and trade-offs](docs/design_decisions/decisions.md)
- [Experiment methodology](docs/experiments/README.md)
- [Project status note](PROJECT_STATUS.md)
- [Five-minute and other sustained runs](results/sustained.jsonl)
- [Full-system benchmark summary](results/full_suite/summary.json)
- [Kafka lag samples](results/full_suite/kafka_lag_samples.jsonl)
- [Load / query / index benchmark records](results/bench.jsonl)
- [Fault-injection records](results/faults.jsonl)

---

**AETHER — a hands-on implementation of asynchronous event ingestion, partitioned processing, sharded persistence, and measured failure behavior.**
