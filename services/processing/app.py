"""Processing worker: consumes events and stores them.

Delivery guarantee: at-least-once. Offsets are committed only after every polled
record is stored or dead-lettered. Inserts are idempotent on event_id, so
redelivery creates no duplicate rows. This is not exactly-once.

One process uses one CPU core; scale out with PROCESSING_REPLICAS.
"""

import asyncio
import json
import logging

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError
from opentelemetry import propagate, trace
from prometheus_client import Counter, Gauge, start_http_server
from redis.asyncio import Redis

from services.processing.processor import Processor
from services.storage.writer import Writer, is_data_error
from shared import logging as logs
from shared.config import env, env_int, env_list
from shared.observability import resources  # noqa: F401
from shared.observability.tracing import setup_tracing
from shared.process import stop_event
from shared.resilience import backoff

LAG = Gauge("aether_consumer_lag", "Records not yet committed.", ["partition"])
ASSIGNED = Gauge("aether_assigned_partitions", "Partitions owned by this worker.")
KAFKA_UP = Gauge("aether_kafka_up", "1 if broker metadata can be fetched.")
CIRCUIT = Gauge("aether_circuit_state", "0 closed, 1 open, 2 half-open.", ["target"])
FAILURES = Counter("aether_consumer_failures_total", "Fetch and commit errors.")
INVALIDATION = Counter("aether_cache_invalidation_failures_total", "Stale results possible until TTL expiry.")
log = logging.getLogger("processing")


async def retry_until_up(what: str, action):
    attempt = 0
    while True:
        try:
            return await action()
        except (KafkaError, OSError) as exc:
            log.warning("waiting for %s: %r", what, exc)
            await asyncio.sleep(backoff(attempt, 0.5, 5))
            attempt += 1


async def ensure_topics(brokers: str, topics: dict[str, int]) -> None:
    """Create missing topics. An existing topic keeps its partition count."""
    admin = AIOKafkaAdminClient(bootstrap_servers=brokers)
    await admin.start()
    try:
        for name, partitions in topics.items():
            try:
                reply = await admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
            except TopicAlreadyExistsError:
                continue
            for error in getattr(reply, "topic_errors", []):
                if error[1] not in (0, TopicAlreadyExistsError.errno):
                    raise KafkaError(f"cannot create {name}: {error}")
    finally:
        await admin.close()


async def monitor(consumer: AIOKafkaConsumer, processor: Processor) -> None:
    while True:
        await asyncio.sleep(2)
        for shard, breaker in enumerate(processor.breakers):
            CIRCUIT.labels(f"postgres-{shard}").set(breaker.state)
        try:
            async with asyncio.timeout(1.5):
                await consumer.topics()
                assigned = consumer.assignment()
                ends = await consumer.end_offsets(assigned) if assigned else {}
                LAG.clear()
                ASSIGNED.set(len(assigned))
                for tp, end in ends.items():
                    committed = await consumer.committed(tp)
                    LAG.labels(str(tp.partition)).set(end - (committed or 0))
            KAFKA_UP.set(1)
        except Exception as exc:  # monitoring must never stop the worker
            KAFKA_UP.set(0)
            log.debug("monitor: %r", exc)


async def main() -> None:
    logs.setup("processing")
    setup_tracing("processing")
    stopping = stop_event()
    brokers = env("KAFKA_BROKERS", "127.0.0.1:9092")
    topic, dlq = env("KAFKA_TOPIC", "events"), env("KAFKA_DLQ_TOPIC", "events.dlq")
    host, port = env("METRICS_ADDR", "127.0.0.1:9111").rsplit(":", 1)

    await retry_until_up("Kafka topics",
                         lambda: ensure_topics(brokers, {topic: env_int("KAFKA_PARTITIONS", 6), dlq: 1}))

    pools = [await asyncpg.create_pool(dsn, min_size=0, max_size=env_int("DB_POOL_SIZE", 10), timeout=2)
             for dsn in env_list("SHARD_DSNS")]
    cache = Redis.from_url(env("REDIS_URL"), socket_timeout=1, socket_connect_timeout=1)
    producer = AIOKafkaProducer(bootstrap_servers=brokers, enable_idempotence=True)
    await producer.start()
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=brokers, group_id=env("KAFKA_GROUP", "processing"),
        enable_auto_commit=False, auto_offset_reset="earliest",
        session_timeout_ms=10_000, heartbeat_interval_ms=3_000)  # detects a dead worker in about 10 s
    await consumer.start()

    async def dead_letter(record, reason: str) -> None:
        headers = [*record.headers, ("x-error", reason[:500].encode())]
        async with asyncio.timeout(5):
            await producer.send_and_wait(dlq, record.value, key=record.key, headers=headers)
        try:
            event_id = json.loads(record.value)["event_id"]
            await cache.set(f"status:{event_id}", reason[:500], ex=86400)
        except Exception as exc:
            log.warning("could not record dead-letter status: %r", exc)

    async def invalidate(types: list[str]) -> None:
        """Bump generation counters; see services/query/cache.py."""
        try:
            async with cache.pipeline(transaction=False) as pipe:
                pipe.incr("gen:all")
                for event_type in set(types):
                    pipe.incr(f"gen:type:{event_type}")
                await pipe.execute()
        except Exception as exc:
            INVALIDATION.inc()
            log.warning("cache invalidation failed: %r", exc)

    processor = Processor(Writer(pools, json.dumps), dead_letter, invalidate, is_data_error,
                          concurrency=env_int("WORKER_CONCURRENCY", 8),
                          batch_size=env_int("WORKER_BATCH_SIZE", 200))
    start_http_server(int(port), host)  # /metrics; any path answers, so it doubles as liveness
    watcher = asyncio.create_task(monitor(consumer, processor))
    tracer = trace.get_tracer("processing")
    poll = env_int("WORKER_POLL_RECORDS", 2000)
    log.info("consuming %s", topic)

    async def handle(batches: dict) -> None:
        records = [r for rs in batches.values() for r in rs]
        # One span per batch, linked to the producer trace of its first record.
        parent = propagate.extract({k: v.decode() for k, v in records[0].headers})
        with tracer.start_as_current_span("process batch", context=parent, kind=trace.SpanKind.CONSUMER):
            await processor.process(records)
        try:
            await consumer.commit({tp: rs[-1].offset + 1 for tp, rs in batches.items()})
        except KafkaError as exc:
            FAILURES.inc()
            log.warning("commit failed; records may be redelivered: %r", exc)

    while not stopping.is_set():
        try:
            batches = await consumer.getmany(timeout_ms=500, max_records=poll)
        except KafkaError as exc:
            FAILURES.inc()
            log.warning("fetch failed: %r", exc)
            await asyncio.sleep(1)
            continue
        if not batches:
            continue
        work = asyncio.create_task(handle(batches))
        waiter = asyncio.create_task(stopping.wait())
        await asyncio.wait({work, waiter}, return_when=asyncio.FIRST_COMPLETED)
        waiter.cancel()
        if not work.done():  # shutting down: give the batch a grace period
            await asyncio.wait({work}, timeout=env_int("SHUTDOWN_GRACE_SECONDS", 15))
        if work.done():
            work.result()
        else:
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
            log.warning("batch abandoned; it will be redelivered")

    log.info("shutting down")
    watcher.cancel()
    await consumer.stop()  # leaves the group so partitions move immediately
    await producer.stop()
    await cache.aclose()
    for pool in pools:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
