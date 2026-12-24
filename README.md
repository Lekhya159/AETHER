# AETHER

Distributed event-processing platform, written in Python.

**Status: source package; runtime verification is still pending.** See [PROJECT_STATUS.md](PROJECT_STATUS.md).

## You need

- Python 3.11 or newer
- PostgreSQL 14+ running locally
- A Kafka-compatible broker on `127.0.0.1:9092` (Apache Kafka runs on Windows with Java;
  Redpanda needs Linux or WSL)
- Redis on `127.0.0.1:6379` (on Windows: Memurai, or Redis inside WSL)
- Optional: Prometheus, Grafana, Jaeger

## Run on Windows PowerShell

Run these commands from the extracted `AETHER` project directory:

```powershell
python scripts\bootstrap.py
# The first run creates .env and stops. Edit POSTGRES_ADMIN_DSN in .env.
python scripts\bootstrap.py
.venv\Scripts\python.exe scripts\stack.py up
.venv\Scripts\python.exe scripts\stack.py status
.venv\Scripts\python.exe frontend\app.py
```

Open `http://127.0.0.1:8090`. Stop the services with
`.venv\Scripts\python.exe scripts\stack.py down`.

PostgreSQL, a Kafka-compatible broker, and Redis must be running before `stack.py up`.
The bootstrap script installs Python dependencies and creates the configured PostgreSQL
roles, databases, tables, and indexes. It does not install or start those external services.

On Linux or macOS use `.venv/bin/python`. Logs are in `.run/logs/`.

## Web UI

The UI uses server-rendered HTML and CSS; it does not require NiceGUI or JavaScript. It
contains a live system map and charts, a simulator (traffic, duplicates, bad events, service
controls and event tracing), flowcharts, and stored events. The live frame refreshes every
two seconds, so a small visual refresh is expected. The UI has no login and listens on
127.0.0.1 only; do not expose it to a network.

## API

Interactive docs: http://127.0.0.1:8080/docs. Send `X-API-Key` with a value from `.env`.

| Method and path | Role | Purpose |
|---|---|---|
| `POST /v1/events` | writer, admin | Ingest one event |
| `POST /v1/events/batch` | writer, admin | Ingest up to 500 |
| `GET /v1/events` | reader, admin | Filter: `event_type`, `source`, `partition_key`, `start`, `end`, `limit`, `cursor`, `cache`, `allow_partial` |
| `GET /v1/events/{id}` | reader, admin | Look up one |
| `GET /v1/events/{id}/status` | reader, admin | `stored`, `dead_lettered` or `unknown` |
| `GET /v1/stats/aggregate` | reader, admin | `group_by=event_type\|minute\|hour\|day` |

```json
{"event_type": "order.created", "source": "shop", "partition_key": "customer-42",
 "payload": {"total": 10}}
```

`202` lists `accepted` and `rejected` IDs. Retry anything not accepted **with the same
`event_id`**; it cannot be stored twice. The gRPC interface is
`shared/schemas/aether.proto` (port 55051 by default, header `x-internal-token`, internal use).

## Test

```
.venv\Scripts\python scripts\run_tests.py unit          # no servers needed
.venv\Scripts\python scripts\run_tests.py integration   # stack must be up
.venv\Scripts\python scripts\run_tests.py fault         # stack must be up
```

A skip message starting `INFRASTRUCTURE` or `CONFIGURATION` means a test did not run.
Broker and database outage tests need the `*_STOP_CMD` / `*_START_CMD` values in `.env`.

## Benchmark

```
.venv\Scripts\python benchmarks\bench.py load --events 100 1000 10000 100000
.venv\Scripts\python benchmarks\bench.py compare --setting PROCESSING_REPLICAS --values 1 2
.venv\Scripts\python benchmarks\bench.py compare --setting WORKER_CONCURRENCY --values 1 8
.venv\Scripts\python benchmarks\bench.py compare --setting KAFKA_PARTITIONS --values 1 6 12
.venv\Scripts\python benchmarks\bench.py compare --setting WORKER_BATCH_SIZE --values 1 50 500
.venv\Scripts\python benchmarks\bench.py query
.venv\Scripts\python benchmarks\bench.py index
```

Results are appended to `results/bench.jsonl`. `compare` restarts services.

## Monitoring

1. `prometheus --config.file=monitoring/prometheus/prometheus.yml`
2. `python scripts/make_dashboard.py`, then import `monitoring/dashboards/aether.json` in Grafana.
3. For traces, run Jaeger and set `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317`.

## More

[Architecture](docs/architecture/overview.md) ·
[Decisions and concepts](docs/design_decisions/decisions.md) ·
[Experiments](docs/experiments/README.md)
