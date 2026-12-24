# Architecture

```mermaid
flowchart LR
  C[Client] -->|REST + API key| G[API gateway]
  G -->|gRPC, round robin| I[Ingestion x N]
  G -->|HTTP, round robin| Q[Query x N]
  I -->|keyed records| K[(Kafka: events)]
  K -->|consumer group| W[Workers x N]
  W -->|bad records| D[(events.dlq)]
  W -->|batched insert| S0[(PostgreSQL shard 0)]
  W --> S1[(PostgreSQL shard 1)]
  W -->|bump generation| R[(Redis)]
  Q --> R
  Q --> S0
  Q --> S1
  G --> R
```

## Write path

1. Gateway authenticates, rate limits, validates and assigns an `event_id`.
2. Ingestion validates again, chooses the partition key and publishes. It answers
   "accepted" only after the broker acknowledges.
3. A worker polls, groups by shard, inserts in batches, then commits offsets.

## Read path

Gateway to query service to Redis; on a miss, the shards. A `partition_key` filter
reaches one shard; other queries fan out and merge.

## Partitioning

`virtual partition = FNV-1a(partition_key) mod 64`, `shard = virtual partition mod shards`.
Changing the shard count moves keys, and no migration tool exists.
Kafka partitions are chosen separately, by Kafka's own hash of the same key.

## Guarantees

| Property | Guarantee |
|---|---|
| Delivery | At-least-once, not exactly-once |
| Storage | One row per `event_id` for a given partition key |
| Ordering | None promised (events are immutable inserts) |
| Read after write | Eventual: visible once a worker has stored it |
| Cache | Invalidated after writes. If invalidation fails, stale for at most the TTL |
| Cross-shard reads | No shared snapshot |
| Replication | None configured. Durability is that of one broker and one PostgreSQL server |

Reusing an `event_id` with a different partition key can store it on two shards.

## Failure behaviour (design intent, not yet measured)

| Failure | Expected behaviour |
|---|---|
| Worker dies | Partitions move after about 10 s; uncommitted records are redelivered |
| Ingestion down | Gateway returns 503; client retries with the same ID |
| Broker down | Ingestion reports failures; no false "accepted" |
| One shard down | Workers retry and **all** consumption stalls behind it; Kafka buffers. Queries return 503, or partial with `allow_partial=true` |
| Redis down | Queries bypass the cache; rate limiting is off; dead-letter status is lost |
| Gateway down | Outage: a single instance, with no load balancer in front |

## Security

API keys with roles, an internal token, separate writer and reader database roles,
secrets only in `.env`. All services bind to 127.0.0.1. There is **no TLS**, between
services or to clients, so do not expose this to a network as it is.
