# Decisions and concepts

## Decisions

- **Python only**, at the owner's request. The original brief's Go and C++ parts are not used.
  One Python process uses one core, so throughput scales with replicas.
- **No Docker or Kubernetes**, at the owner's request. Services are local processes.
- **Two databases on one server** by default. This shows routing, not fault isolation or
  added capacity. Point the DSNs at separate servers for that.
- **No physical replication**: it could not be demonstrated in this setup.
- **Static service lists** built by `scripts/stack.py` stand in for service discovery.
  This is configuration, not dynamic discovery.
- **Monitoring is split by purpose**: the FastAPI-served web UI provides the local live system view; Prometheus and Grafana provide metrics exploration and dashboards.

## Concepts

| Concept | Why / problem solved | How | Trade-off | Test |
|---|---|---|---|---|
| Horizontal scaling | One process saturates | `*_REPLICAS` | More connections and processes | `bench.py compare` |
| Load balancing | Uneven load | gRPC and HTTP round robin, consumer group | Client-side, static list | not covered by an automated test |
| Message partitioning | Parallel consumption | Kafka record key | Hot keys skew load | `bench.py compare` KAFKA_PARTITIONS |
| Consumer groups | Share and take over work | aiokafka group | Rebalance pauses | `test_worker_crash` |
| Concurrency | Waiting on I/O | asyncio tasks, semaphore | One CPU core per process | `bench.py compare` WORKER_CONCURRENCY |
| Idempotency | Redelivery | `ON CONFLICT DO NOTHING` | Needs stable ID and key | `test_redelivery_is_idempotent`, `test_duplicate_events` |
| Retries | Transient errors | Backoff with jitter | Added latency | `test_transient_failures_are_retried` |
| Backpressure | Memory exhaustion | In-flight limit gives 429; workers poll only when free | Clients must retry | `test_backpressure_reservation` |
| Fault tolerance | Component loss | Buffering, circuit breakers, DLQ | A down shard stalls consumption | fault suite |
| Consistency | Stale reads | At-least-once plus generation keys | Eventual visibility | `test_cache_is_used_and_invalidated` |
| Service discovery | Finding instances | Lists from `stack.py` | No automatic registration | not covered |
| Tracing | Debugging across services | OpenTelemetry; trace context in Kafka headers; one span per batch | Batch spans follow the first record only | manual, in Jaeger |
| Caching | Repeated queries | Redis cache-aside, TTL | Low hit ratio under constant writes | `bench.py query` |
| Indexing | Slow scans | Filter plus time composite indexes | Slower inserts | `bench.py index` |
| Failure recovery | Resume without loss | Commit after store | Reprocessing | fault suite |
