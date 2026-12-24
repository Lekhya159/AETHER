# AETHER — Project Status

**Snapshot: 24 December 2026**

AETHER is a Python distributed event-processing project with a FastAPI gateway, gRPC ingestion, Kafka-backed processing workers, two logical PostgreSQL shards, Redis query caching, Prometheus instrumentation, and a local HTML/CSS dashboard.

## Verification snapshot

| Area | Evidence in the repository |
|---|---|
| GitHub Actions unit job | **31 passed** on the last completed CI run before the latest README-only update |
| Five-minute sustained workload | **1,334,800 events**, 4,446.32 events/s, 0% reported event error |
| Thirty-minute soak | **8,257,300 events**, 4,586.91 events/s, 0% reported event error |
| Concurrency 8 / 16 / 32 | 0% reported event error in the saved full-suite run |
| Concurrency 64 | **Failed**: 84.109% event error rate, 28,385 failed requests |
| Fault-injection artifact | Seven scenario records in `results/faults.jsonl`; all report zero lost events |
| Full-suite result | **FAILED overall** (`overall_passed: false`) because concurrency 64 did not meet the zero-error criterion |

CI history: [completed unit workflow run](https://github.com/Lekhya159/AETHER/actions/runs/51536041032). The latest README commit triggers a new documentation-only CI run; see GitHub Actions for its current state.

## Implemented components

- FastAPI gateway with role-based API-key checks, rate limiting, request IDs, and routing.
- Python gRPC ingestion service using `grpc.aio`.
- Kafka publishing and consumer workers using `aiokafka`.
- PostgreSQL inserts and queries across two configured logical shards.
- Deterministic FNV-1a routing through 64 virtual partitions.
- Redis cache-aside reads and generation-based cache invalidation.
- Retries, circuit breakers, backpressure, and dead-letter handling.
- Prometheus metrics and optional OpenTelemetry tracing.
- Local server-rendered HTML/CSS dashboard and event simulator.
- Unit, integration, and fault-injection test code plus benchmark runners.

## Not included

- Docker, Docker Compose, or Kubernetes deployment.
- Go/franz-go, C++, or JavaScript frontend.
- Physical PostgreSQL or Kafka replication.
- TLS, an external load balancer, or dynamic service discovery.
- Exactly-once event processing.

PostgreSQL, Kafka, and Redis are external prerequisites. `scripts/stack.py` starts local Python services only.

## Known constraints

- The default two PostgreSQL shard databases share one PostgreSQL server; they are logical shards, not separate failure domains.
- Kafka topics are created with replication factor 1.
- The gateway runs as one process by default.
- The gateway has a measured capacity issue at client concurrency 64; the saved run showed 98.30% of one logical CPU core used by the gateway. The root cause has not been conclusively established.
- The dashboard has no authentication and must remain bound to localhost.
- Redis rate limiting fails open when Redis is unavailable; query reads can bypass the cache.
- The recorded benchmarks are local workload results, not production SLAs.

## Evidence files

- `results/sustained.jsonl`
- `results/full_suite/summary.json`
- `results/full_suite/kafka_lag_samples.jsonl`
- `results/bench.jsonl`
- `results/faults.jsonl`
- `benchmarks/sustained.py`
- `benchmarks/full_suite.py`
- `benchmarks/bench.py`
