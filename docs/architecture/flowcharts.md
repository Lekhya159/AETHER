# Flowcharts

The web UI draws its own HTML/CSS versions of these in `frontend/app.py`; change both together.

## Write path

```mermaid
flowchart TD
  A[Client sends event] --> B{API key and rate limit OK?}
  B -- no --> B1[401 / 403 / 429]
  B -- yes --> C{Schema valid?}
  C -- no --> C1[422]
  C -- yes --> D{Ingestion has capacity?}
  D -- no --> D1[429 backpressure]
  D -- yes --> E[Publish to Kafka by partition key]
  E --> F{Broker acknowledged?}
  F -- no --> F1[503: retry with same event_id]
  F -- yes --> G[202 accepted]
  G -.asynchronous.-> H[Worker stores it]
```

## Worker processing

```mermaid
flowchart TD
  A[Poll records] --> B{Envelope valid?}
  B -- no --> X[Dead-letter topic]
  B -- yes --> C[Group by shard, make batches]
  C --> D[INSERT ON CONFLICT DO NOTHING]
  D --> E{Result}
  E -- stored or duplicate --> F[Invalidate cache]
  E -- bad row --> G[Retry rows one by one] --> X
  E -- database unavailable --> H[Backoff and circuit breaker] --> D
  F --> I[Commit offsets]
  X --> I
```

## Read path

```mermaid
flowchart TD
  A[Query request] --> B{In Redis?}
  B -- hit --> C[Return cached result]
  B -- miss or Redis down --> D{partition_key given?}
  D -- yes --> E[Query one shard]
  D -- no --> F[Query all shards and merge]
  E --> G[Cache if complete]
  F --> G
  G --> H[Return result]
```

## Worker crash recovery

```mermaid
sequenceDiagram
  participant K as Kafka
  participant A as Worker 0
  participant B as Worker 1
  participant P as PostgreSQL
  K->>B: records
  B->>P: insert
  Note over B: crashes before commit
  Note over K: session timeout (about 10 s)
  K->>A: same records again
  A->>P: insert, duplicates skipped
  A->>K: commit offsets
```

## Partitioning

```mermaid
flowchart LR
  K[partition_key] --> H[FNV-1a hash] --> V[virtual partition 0 to 63] --> S[shard = vp mod shard count]
  K --> KH[Kafka key hash] --> KP[Kafka partition] --> W[one worker in the group]
```
