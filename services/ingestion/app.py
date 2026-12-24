"""Ingestion service: accepts events over gRPC and publishes them to Kafka."""

import asyncio
import hmac
import json
import logging
from datetime import datetime, timezone

import grpc
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from opentelemetry import propagate
from prometheus_client import Counter, Histogram, start_http_server

from shared import logging as logs
from shared.config import env, env_int
from shared.observability import resources  # noqa: F401
from shared.observability.tracing import setup_tracing
from shared.process import stop_event
from shared.resilience import backoff
from shared.schemas import envelope
from shared.schemas.pb import aether_pb2, aether_pb2_grpc

MAX_BATCH = 500
PUBLISHED = Counter("aether_events_published_total", "Events acknowledged by the broker.")
FAILED = Counter("aether_publish_failures_total", "Events not acknowledged.")
REJECTED = Counter("aether_backpressure_rejections_total", "Batches refused: too many events in flight.")
LATENCY = Histogram("aether_publish_duration_seconds", "Batch publish latency.")
log = logging.getLogger("ingestion")


class Inflight:
    """Bounds unacknowledged events (backpressure)."""

    def __init__(self, limit: int) -> None:
        self.limit, self.count = limit, 0

    def reserve(self, n: int) -> bool:
        if self.count + n > self.limit:
            return False
        self.count += n
        return True

    def release(self, n: int = 1) -> None:
        self.count -= n


class Ingestion(aether_pb2_grpc.IngestionServicer):
    def __init__(self, producer, topic: str, token: str, strategy: str, max_inflight: int,
                 ack_timeout: float = 6.0) -> None:
        self.producer, self.topic, self.token, self.strategy = producer, topic, token, strategy
        self.inflight, self.ack_timeout = Inflight(max_inflight), ack_timeout

    async def Publish(self, request, context):
        metadata = dict(context.invocation_metadata() or ())
        if not hmac.compare_digest(metadata.get("x-internal-token", "").encode(), self.token.encode()):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "invalid internal token")
        total = len(request.events)
        if not 1 <= total <= MAX_BATCH:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"batch must contain 1 to {MAX_BATCH} events")
        if not self.inflight.reserve(total):
            REJECTED.inc()
            await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "ingestion is at capacity")

        request_id = metadata.get("x-request-id", "")
        trace_headers: dict[str, str] = {}
        propagate.inject(trace_headers)
        headers = [("x-request-id", request_id.encode()),
                   *((k, v.encode()) for k, v in trace_headers.items())]
        results: list = [None] * total
        pending: dict = {}
        now = datetime.now(timezone.utc)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.ack_timeout

        with LATENCY.time():
            for index, item in enumerate(request.events):
                try:
                    event = envelope.build(
                        event_id=item.event_id, event_type=item.event_type, source=item.source,
                        partition_key=item.partition_key, occurred_at=item.occurred_at,
                        payload_json=item.payload_json, strategy=self.strategy, now=now)
                except ValueError as exc:
                    results[index] = aether_pb2.Result(event_id=item.event_id, error=str(exc))
                    self.inflight.release()
                    continue
                try:
                    async with asyncio.timeout_at(deadline):
                        future = await self.producer.send(
                            self.topic, json.dumps(event).encode(),
                            key=event["partition_key"].encode(), headers=headers)
                except (KafkaError, TimeoutError) as exc:
                    FAILED.inc()
                    self.inflight.release()
                    results[index] = aether_pb2.Result(event_id=event["event_id"], error=f"publish failed: {exc!r}")
                    continue
                # The slot is held until the broker answers, even if this request gives up.
                future.add_done_callback(self._done)
                pending[future] = (index, event["event_id"])

            if pending:
                await asyncio.wait(pending, timeout=max(0, deadline - loop.time()))

        for future, (index, event_id) in pending.items():
            if not future.done():
                # Outcome unknown: it may still be written. Retrying the same ID is safe.
                results[index] = aether_pb2.Result(event_id=event_id, error="acknowledgement timed out")
            elif future.cancelled() or future.exception():
                results[index] = aether_pb2.Result(event_id=event_id, error="publish failed")
            else:
                results[index] = aether_pb2.Result(event_id=event_id, accepted=True)
        return aether_pb2.PublishResponse(results=results)

    def _done(self, future) -> None:
        self.inflight.release()
        if future.cancelled() or future.exception():
            FAILED.inc()
        else:
            PUBLISHED.inc()


async def main() -> None:
    logs.setup("ingestion")
    if setup_tracing("ingestion"):
        from opentelemetry.instrumentation.grpc import GrpcAioInstrumentorServer
        GrpcAioInstrumentorServer().instrument()
    stopping = stop_event()
    brokers = env("KAFKA_BROKERS", "127.0.0.1:9092")

    attempt = 0
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=brokers, enable_idempotence=True, linger_ms=5,
                                    request_timeout_ms=5000)
        try:
            await producer.start()
            break
        except (KafkaError, OSError) as exc:
            await producer.stop()
            log.warning("waiting for Kafka: %r", exc)
            await asyncio.sleep(backoff(attempt, 0.5, 5))
            attempt += 1

    server = grpc.aio.server(options=[("grpc.max_receive_message_length", 40 << 20),
                                      ("grpc.so_reuseport", 0)])
    aether_pb2_grpc.add_IngestionServicer_to_server(
        Ingestion(producer, env("KAFKA_TOPIC", "events"), env("INTERNAL_TOKEN"),
                  env("PARTITION_KEY_FIELD", "partition_key"), env_int("MAX_INFLIGHT_EVENTS", 5000)),
        server)
    address = env("GRPC_ADDR", "127.0.0.1:55051")
    server.add_insecure_port(address)
    await server.start()
    host, port = env("METRICS_ADDR", "127.0.0.1:9101").rsplit(":", 1)
    start_http_server(int(port), host)  # started last: answering means ready
    log.info("listening on %s", address)

    await stopping.wait()
    log.info("shutting down")
    await server.stop(grace=10)
    try:
        async with asyncio.timeout(10):
            await producer.stop()  # flushes buffered records
    except TimeoutError:
        log.warning("unflushed records at shutdown")


if __name__ == "__main__":
    asyncio.run(main())

