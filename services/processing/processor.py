"""Turns polled Kafka records into stored or dead-lettered events."""

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone

from prometheus_client import Counter, Histogram

from services.storage.metrics import DB_LATENCY
from services.storage.router import shard_for
from shared.resilience import CircuitBreaker, CircuitOpenError, backoff
from shared.schemas.envelope import validate

PROCESSED = Counter("aether_events_processed_total", "Events newly stored.")
DUPLICATES = Counter("aether_events_duplicate_total", "Deliveries skipped: already stored.")
DEAD = Counter("aether_events_dead_lettered_total", "Events sent to the dead-letter topic.")
RETRIES = Counter("aether_processing_retries_total", "Retried database writes and publishes.")
DELAY = Histogram("aether_processing_delay_seconds", "Time from ingestion to storage.",
                  buckets=(.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120))
log = logging.getLogger("processor")


class Processor:
    def __init__(self, writer, dead_letter: Callable[[object, str], Awaitable[None]],
                 stored: Callable[[list[str]], Awaitable[None]], is_data_error: Callable[[Exception], bool],
                 *, concurrency: int = 8, batch_size: int = 200,
                 backoff_base: float = 0.1, backoff_max: float = 5.0) -> None:
        self.writer, self.dead_letter, self.stored = writer, dead_letter, stored
        self.is_data_error = is_data_error
        self.batch_size = batch_size
        self.base, self.maximum = backoff_base, backoff_max
        self.slots = asyncio.Semaphore(concurrency)  # 1 means sequential
        self.breakers = [CircuitBreaker(cooldown=backoff_max) for _ in range(writer.shards)]

    async def process(self, records: list) -> None:
        """Returns only when every record is stored or dead-lettered, which is the
        condition for committing offsets. Transient failures are retried until the
        task is cancelled."""
        per_shard: list[list] = [[] for _ in range(self.writer.shards)]
        for record in records:
            try:
                event = validate(json.loads(record.value))
            except ValueError as exc:
                await self._reject(record, f"invalid event: {exc}")
                continue
            per_shard[shard_for(event["partition_key"], self.writer.shards)].append((record, event))

        async with asyncio.TaskGroup() as group:
            for shard, items in enumerate(per_shard):
                for start in range(0, len(items), self.batch_size):
                    group.create_task(self._bounded(shard, items[start:start + self.batch_size]))

    async def _bounded(self, shard: int, items: list) -> None:
        async with self.slots:
            await self._write(shard, items)

    async def _write(self, shard: int, items: list) -> None:
        events = [event for _, event in items]
        breaker, attempt = self.breakers[shard], 0
        while True:
            try:
                breaker.check()
            except CircuitOpenError:
                await asyncio.sleep(self.maximum / 4)
                continue
            try:
                with DB_LATENCY.labels(str(shard), "insert").time():
                    added = await self.writer.insert_batch(shard, events)
            except asyncio.CancelledError:
                breaker.failure()  # never leave a probe hanging
                raise
            except Exception as exc:
                if self.is_data_error(exc):
                    breaker.success()  # the database is healthy; the row is not
                    if len(items) == 1:
                        await self._reject(items[0][0], f"rejected by database: {exc}")
                    else:
                        for item in items:  # isolate the bad row
                            await self._write(shard, [item])
                    return
                breaker.failure()
                RETRIES.inc()
                log.warning("insert on shard %s failed (attempt %s): %r", shard, attempt, exc)
                await asyncio.sleep(backoff(attempt, self.base, self.maximum))
                attempt += 1
                continue
            breaker.success()
            PROCESSED.inc(added)
            DUPLICATES.inc(len(events) - added)
            now = datetime.now(timezone.utc)
            for event in events:
                DELAY.observe((now - datetime.fromisoformat(event["ingested_at"])).total_seconds())
            # Also for duplicates: an earlier attempt may have stored the rows and
            # crashed before invalidating the cache.
            await self.stored([event["event_type"] for event in events])
            return

    async def _reject(self, record, reason: str) -> None:
        attempt = 0
        while True:
            try:
                await self.dead_letter(record, reason)
                break
            except Exception as exc:
                RETRIES.inc()
                log.warning("dead-letter publish failed: %r", exc)
                await asyncio.sleep(backoff(attempt, self.base, self.maximum))
                attempt += 1
        DEAD.inc()
        log.warning("dead-lettered partition=%s offset=%s: %s", record.partition, record.offset, reason)
