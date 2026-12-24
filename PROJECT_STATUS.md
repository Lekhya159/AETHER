# Project status (24 December 2026)

## Verification

The source has received a static Python syntax check: all 46 Python files parsed successfully.
No services, unit tests, integration tests, fault tests, or benchmarks have been executed.
Runtime behaviour therefore remains unverified.

## Included

Python API gateway, gRPC ingestion service, Kafka processing workers, PostgreSQL shard
storage, Redis query cache, retry and circuit-breaker logic, metrics and tracing, FastAPI
web UI (server-rendered HTML and CSS), simulator, flowcharts, setup scripts, tests,
benchmarks, and documentation.

## Not included

- Docker, Docker Compose, or Kubernetes
- Go, C++, or NiceGUI
- JavaScript frontend code
- Physical database or broker replication
- TLS, a second gateway instance, or an external load balancer
- Dynamic service discovery
- Benchmark or failure-recovery results

## Runtime prerequisites

- Python 3.11 or newer
- PostgreSQL 14 or newer
- A Kafka-compatible broker at the configured `KAFKA_BROKERS` address
- Redis at the configured `REDIS_URL` address

The bootstrap script installs Python packages and provisions PostgreSQL objects. It does not
install or start PostgreSQL, Kafka, or Redis. Configure `.env` before the second bootstrap run.

## Known limitations / checks still required

- The web UI has no login and must remain bound to localhost.
- The live view refreshes its frame every two seconds; CSS animations restart on refresh.
- Windows process startup and graceful shutdown need an actual Windows run-through.
- Kafka topic creation, consumer lag monitoring, Redis behaviour, and database recovery
  need integration testing against the selected local service versions.
- Fault-test timing may need adjustment on slower machines.
