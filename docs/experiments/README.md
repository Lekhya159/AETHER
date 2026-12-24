# Experiments

**No results yet.** Nothing has been run. Fill the tables from `results/*.jsonl`.

## Method

Record the machine, `.env` settings and repeat count (the scripts save them). Close other
heavy programs. Use at least 3 repeats and report mean and spread.

## Fault injection (`results/faults.jsonl`)

| Scenario | Detection (s) | Recovery (s) | Lost | Duplicate rows | Backlog | Recovery events/s |
|---|---|---|---|---|---|---|
| Worker crash | | | | | | |
| Ingestion outage | | | | | | |
| Duplicate events | n/a | | | | | |
| Overload | n/a | | | | | |
| Broker restart | | | | | | |
| Database outage | | | | | | |
| 200 ms database latency | n/a | | | | | |

## Benchmarks (`results/bench.jsonl`)

| Comparison | Values | Result |
|---|---|---|
| Workers | 1, 2 | |
| Concurrency (sequential vs concurrent) | 1, 8 | |
| Kafka partitions | 1, 6, 12 | |
| Batch size | 1, 50, 500 | |
| Query cache | off, on | |
| Index strategy | none, type, time, composite | |
