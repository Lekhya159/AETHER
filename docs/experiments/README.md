# AETHER — Benchmark and Fault-Injection Results

This page summarizes the measurements stored in `results/`. It replaces the original empty-results template. All numbers below are copied from committed JSON / JSONL artifacts; they are not fresh benchmark runs.

## Host and baseline configuration

| Item | Recorded value |
|---|---|
| OS | Windows 11 (`10.0.26200`) |
| Logical CPUs | 16 |
| RAM | 23.7 GB |
| Processing replicas | 2 |
| Kafka partitions | 6 |
| Client batch size | 100 |
| Worker concurrency | 8 |
| Worker batch size | 200 |
| PostgreSQL layout | 2 logical shard databases on one server |

The full-system report was recorded between **2026-12-23 23:39 UTC** and **2026-12-24 00:20 UTC**.

## Sustained workloads

### Five-minute run

Source: `results/sustained.jsonl`, timestamp `2026-12-23T22:40:36Z`.

| Metric | Result |
|---|---:|
| Actual workload duration | 300.16 s |
| Events accepted | 1,334,800 |
| Events processed | 1,334,800 |
| Accepted throughput | 4,446.32 events/s |
| Reported event error rate | 0% |
| Rejected requests | 0 |
| Failed requests | 0 |
| Drain time | 0.92 s |
| Weighted mean ingestion-to-storage delay | 154.89 ms |
| Shard 0 p99 ingestion-to-storage delay | 187.29 ms |
| Shard 1 p99 ingestion-to-storage delay | 188.41 ms |

### Thirty-minute soak

Source: `results/full_suite/summary.json`, phase `soak_30m`.

| Metric | Result |
|---|---:|
| Actual workload duration | 1,800.19 s |
| Events accepted | 8,257,300 |
| Events processed | 8,257,300 |
| Accepted throughput | 4,586.91 events/s |
| Reported event error rate | 0% |
| Rejected requests | 0 |
| Failed requests | 0 |
| Drain time | 37.12 s |
| Maximum sampled Kafka group-lag estimate | 6,571 |
| Final sampled Kafka group-lag estimate | 0 |
| Weighted mean ingestion-to-storage delay | 171.17 ms |
| Shard 0 p99 ingestion-to-storage delay | 580.05 ms |
| Shard 1 p99 ingestion-to-storage delay | 609.59 ms |

Lag is calculated from processing-worker Prometheus gauges as committed-offset estimates. The two shard percentiles are not pooled.

## Concurrency scaling

Source: `results/full_suite/summary.json`; each phase ran for 120 seconds with batch size 100.

| Client concurrency | Events accepted | Accepted throughput | Event error rate | Failed requests | Drain complete |
|---:|---:|---:|---:|---:|---|
| 8 | 539,200 | 4,482.28 events/s | 0% | 0 | Yes |
| 16 | 539,700 | 4,482.89 events/s | 0% | 0 | Yes |
| 32 | 542,100 | 4,491.19 events/s | 0% | 0 | Yes |
| 64 | 536,300 | 4,421.93 events/s | **84.109%** | **28,385** | Yes |

The concurrency-64 phase is a failed stress result, despite the accepted events eventually draining. During this phase, the gateway process used 98.30% of one logical CPU core. This points to a likely gateway capacity bottleneck but does not establish the root cause.

`results/full_suite/summary.json` records **`overall_passed: false`** because all workload phases must have a zero event error rate for the suite to pass. The successful 30-minute soak does not turn the full suite into a pass.

## Fault-injection records

Source: `results/faults.jsonl`. Seven scenario records are present.

| Scenario | Accepted | Stored | Lost | Detection | Recovery / additional result |
|---|---:|---:|---:|---:|---|
| Worker crash | 3,000 | 3,000 | 0 | 14.36 s | 0.27 s recovery |
| Ingestion outage | 500 | 500 | 0 | 0.00 s | 0.00 s to accept again (as recorded) |
| Duplicate delivery | 1,000 unique | 1,000 | 0 | n/a | 3,000 deliveries; 2,000 duplicates skipped |
| Overload | 10,807 | 10,807 | 0 | n/a | One HTTP 429 response |
| 200 ms database latency | 2,000 | 2,000 | 0 | n/a | 10.27 s recovery; 194.8 events/s |
| Kafka restart | 500 accepted | 600 observed | 0 | 2.36 s | 0.27 s recovery |
| Database outage | 1,000 | 1,000 | 0 | 1.58 s | 0.53 s recovery; 1,879.7 events/s |

The broker-restart row is reproduced as recorded: the artifact reports 500 accepted, 600 stored, and zero lost. The stored count exceeds accepted, so do not reinterpret it as a clean one-to-one count without investigating the raw event-type records.

The worker-crash and database-latency recovery fields are runner measurements. They should not be interpreted as general service recovery guarantees.

## Small load-run records

Source: `results/bench.jsonl` (nine records).

| Submitted events | Accepted events | Accepted throughput range | Reported error rate |
|---:|---:|---:|---:|
| 1,000 | 1,000 per run | 3,835.2–4,294.3 events/s | 0% |
| 10,000 | 10,000 per run | 3,915.8–4,902.9 events/s | 0% |
| 100,000 | 100,000 per run | 4,613.5–4,854.8 events/s | 0% |

These rows contain three repeats at each size. Values are the accepted throughput recorded for each run, not an average or a maximum theoretical capacity.

## Validation status

- The last completed GitHub Actions unit job checked **31 tests and passed all 31**. The workflow runs `python -m pytest tests/unit`; it does not run the integration or fault-injection directories.
- Integration tests require the local stack. Kafka and PostgreSQL outage tests additionally require configured stop/start commands.
- The current committed full-system benchmark is **not an overall pass**, due to the concurrency-64 phase.
- No result in this document is a production SLA. The measurements were collected on one Windows host with two logical PostgreSQL databases on the same server and no physical replication.

## How the measurements are produced

- `benchmarks/sustained.py` streams batches with bounded client memory, records per-minute request windows, waits for accepted events to process, and writes to `results/sustained.jsonl`.
- `benchmarks/full_suite.py` runs concurrency phases, an idempotency check, a controlled worker-failure phase, and a 30-minute soak by default. It writes `results/full_suite/summary.json` and Kafka lag samples.
- `benchmarks/bench.py` contains load, configuration comparison, query/cache, and index experiments; it appends to `results/bench.jsonl`.
- `tests/fault_injection/test_faults.py` records scenario outcomes in `results/faults.jsonl`.

Useful commands from the repository root (Windows PowerShell):

```powershell
.\.venv\Scripts\python.exe benchmarks\sustained.py --duration 300 --concurrency 8 --batch 100
.\.venv\Scripts\python.exe benchmarks\full_suite.py
.\.venv\Scripts\python.exe benchmarks\bench.py load --events 1000 10000 100000
```

The full-suite command intentionally stops one processing worker during the failure experiment and restarts it. Run it only against a development stack where that interruption is acceptable.

## Raw artifacts

- [Five-minute and sustained records](../../results/sustained.jsonl)
- [Full-system summary](../../results/full_suite/summary.json)
- [Kafka lag samples](../../results/full_suite/kafka_lag_samples.jsonl)
- [Standalone load records](../../results/bench.jsonl)
- [Fault-injection records](../../results/faults.jsonl)
