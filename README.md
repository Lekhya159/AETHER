# AETHER — Distributed Event Processing Platform

AETHER is a distributed, Kafka-backed event-processing platform built using Python, FastAPI, gRPC, Apache Kafka, PostgreSQL, Redis, and Docker.

It demonstrates asynchronous event ingestion, distributed processing, database sharding, caching, fault recovery, backpressure, observability, and performance benchmarking.

## Architecture

```text
                  Clients
                     |
                     v
                API Gateway
                 FastAPI
                     |
                     v
              gRPC Ingestion
                  Python
                     |
                     v
                   Kafka
                     |
              Kafka Partitions
                     |
             +-------+-------+
             |               |
             v               v
        Processing 0    Processing 1
             |               |
             +-------+-------+
                     |
                     v
                 PostgreSQL
                  /       \
                 v         v
              Shard 0    Shard 1
                     |
                     v
                   Redis
                     |
                     v
                Query Service
                     |
                     v
                 API Gateway

                  Dashboard
```

## Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python 3 |
| API Framework | FastAPI |
| RPC Communication | gRPC |
| Event Streaming | Apache Kafka |
| Kafka Client | aiokafka |
| Database | PostgreSQL |
| Database Architecture | Two Logical Shards |
| Caching | Redis |
| Containerization | Docker |
| Monitoring | Prometheus |
| Testing | pytest |
| HTTP Testing | httpx |

**Note:** The ingestion service and Kafka integration are implemented in Python using gRPC and aiokafka.

## Core Features

- Asynchronous event ingestion through HTTP and gRPC.
- Kafka-backed event streaming.
- Partition-based distributed event processing.
- Multiple processing worker instances.
- PostgreSQL-based logical sharding.
- Redis caching with cache invalidation.
- Idempotent event handling and duplicate detection.
- Dead-letter handling for poison events.
- Authentication and role-based access.
- Distributed event querying.
- Pagination and aggregate statistics.
- Backpressure and overload handling.
- Fault injection and recovery testing.
- Prometheus-based observability.
- Sustained-load and concurrency benchmarking.

## Services and Ports

| Service | Port |
|---|---:|
| API Gateway | 8080 |
| Dashboard | 8090 |
| Query Service | 8101 |
| gRPC Ingestion | 55051 |
| Kafka | 9092 |
| Redis | 6379 |
| PostgreSQL | 5432 |

## API Endpoints

Base URL:

```text
http://127.0.0.1:8080
```

| Method | Endpoint | Description |
|---|---|---|
| POST | `/v1/events` | Submit an event |
| POST | `/v1/events/batch` | Submit multiple events |
| GET | `/v1/events` | Retrieve events |
| GET | `/v1/events/{id}` | Retrieve an event by ID |
| GET | `/v1/events/{id}/status` | Check event processing status |
| GET | `/v1/stats/aggregate` | Retrieve aggregated statistics |
| GET | `/readyz` | Readiness check |

Authentication uses the `X-API-Key` header.

Interactive API documentation:

```text
http://127.0.0.1:8080/docs
```

## Project Structure

```text
AETHER/
├── benchmarks/
├── docs/
│   ├── architecture/
│   ├── design_decisions/
│   └── experiments/
├── frontend/
├── monitoring/
│   └── prometheus/
├── scripts/
│   └── stack.py
├── services/
│   ├── api_gateway/
│   ├── ingestion/
│   ├── processing/
│   ├── query/
│   └── storage/
├── shared/
│   ├── config/
│   ├── logging/
│   ├── observability/
│   ├── resilience/
│   └── schemas/
├── tests/
│   ├── fault_injection/
│   ├── integration/
│   └── unit/
├── results/
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

## Local Setup

### Prerequisites

- Windows 11 or a compatible operating system.
- Python 3.12.
- Docker Desktop.
- PostgreSQL 18.
- Git.

### 1. Clone the repository

```bash
git clone https://github.com/Lekhya159/AETHER.git
cd AETHER
```

### 2. Create a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
pip install -r requirements.txt
```

### 4. Configure environment variables

Copy the example configuration:

```powershell
Copy-Item .env.example .env
```

Update `.env` with the required local configuration and credentials.

Never commit the actual `.env` file.

### 5. Start infrastructure

Ensure Docker Desktop and the PostgreSQL service are running.

Start the complete application stack:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py up
```

Check service status:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py status
```

Stop the stack:

```powershell
.\.venv\Scripts\python.exe scripts\stack.py down
```

## Testing

Run the unit tests:

```powershell
python -m pytest tests\unit -v
```

Run integration tests:

```powershell
python -m pytest tests\integration -v
```

Run fault-injection tests:

```powershell
python -m pytest tests\fault_injection -v
```

Run the complete test suite:

```powershell
python -m pytest tests -v
```

### Validated Test Results

Previously validated across separate test executions:

| Category | Passed |
|---|---:|
| Unit Tests | 31 |
| Integration Tests | 8 |
| Fault Injection Tests | 7 |
| **Total** | **46** |

All 46 tests passed across the completed executions.

Fault-injection scenarios included worker crashes, ingestion outages, duplicate events, overload shedding, database latency, Kafka restarts, and database outages.

## Performance Benchmarks

### Five-Minute Sustained Workload

| Metric | Result |
|---|---:|
| Events Accepted / Processed | 1,334,800 |
| Throughput | 4,446.32 events/sec |
| Reported Event Error Rate | 0% |
| Drain Time | 0.92 sec |
| Mean Database Delay | 154.89 ms |
| Per-Shard p99 | ~187–188 ms |

### Thirty-Minute Soak Test

| Metric | Result |
|---|---:|
| Duration | 1,800.19 sec |
| Events Accepted / Processed | 8,257,300 |
| Throughput | 4,586.91 events/sec |
| Rejected Requests | 0 |
| Failed Requests | 0 |
| Reported Event Error Rate | 0% |
| Drain Time | 37.12 sec |
| Maximum Observed Kafka Lag | 6,571 |
| Final Kafka Lag | 0 |

### Concurrency Testing

Concurrency levels 8, 16, and 32 achieved approximately 4,482–4,491 events/sec.

The concurrency-64 stress test experienced an 84.109% event error rate, indicating a capacity limitation under that workload. Gateway saturation was suspected but not conclusively established.

These figures represent previously recorded local benchmark results, not universal performance guarantees.

## Fault Recovery

The system was tested against:

- Processing worker crashes.
- Kafka restarts.
- Database outages.
- Ingestion service outages.
- Duplicate event delivery.
- Database latency.
- Overload conditions.

In a worker-recovery experiment, the surviving worker took all six Kafka partitions after the other worker stopped. It processed 526,800 events in 120 seconds with a reported 0% event error rate.

## Monitoring and Observability

The project includes Prometheus-oriented monitoring and application-level metrics.

Relevant components include:

- Request and event processing metrics.
- Kafka lag measurements.
- Worker health.
- Database performance.
- Service readiness.
- Fault-recovery observations.

## Engineering Scope

AETHER explores practical distributed-systems engineering concepts:

- Event-driven architecture.
- Asynchronous communication.
- Distributed processing.
- Data partitioning and sharding.
- Cache consistency and invalidation.
- Idempotency.
- Fault tolerance.
- Backpressure.
- Load testing.
- Observability and reliability.

## Limitations

- The concurrency-64 benchmark exposed a significant capacity limitation.
- A Windows asyncio pending-task warning was observed during testing.
- Performance measurements depend on the local hardware, configuration, and workload.
- The reported test and benchmark results are local validation results, not production SLAs.

## Repository

GitHub: https://github.com/Lekhya159/AETHER

---

**AETHER — Building and validating distributed event-processing systems.**
