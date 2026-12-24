"""Controlled failures against a running stack. Measurements go to results/faults.jsonl.

"lost" counts events the platform acknowledged but never stored. Every scenario
requires it to be zero. Scenarios that stop Kafka or PostgreSQL need the
*_STOP_CMD / *_START_CMD settings and are otherwise skipped.
"""

import asyncio
import json
import subprocess
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit, urlunsplit

import httpx
import pytest

from scripts import envfile, stack
from tests.client import BASE, client, config, count, make_events, metric, new_type, send, wait_for

WORKERS = int(config.get("PROCESSING_REPLICAS", "2"))


@pytest.fixture(scope="module", autouse=True)
def running():
    try:
        httpx.get(BASE + "/healthz", timeout=3, trust_env=False).raise_for_status()
    except httpx.HTTPError:
        pytest.skip("INFRASTRUCTURE: stack not running; run 'python scripts/stack.py up'")
    yield
    stack.up()  # leave the platform whole whatever happened


@pytest.fixture
def api():
    with client() as c:
        yield c


def record(scenario: str, **values) -> None:
    entry = {"time": datetime.now(timezone.utc).isoformat(), "scenario": scenario, **values}
    path = envfile.ROOT / "results" / "faults.jsonl"
    path.parent.mkdir(exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    print(entry)


def drain(api, kind: str, accepted: set, timeout: float = 120) -> dict:
    """Wait for all acknowledged events; report loss and recovery throughput."""
    before, start = count_or_zero(api, kind), time.monotonic()
    try:
        wait_for(lambda: count(api, kind) >= len(accepted), timeout)
    except AssertionError:
        pass
    seconds, stored = time.monotonic() - start, count_or_zero(api, kind)
    return {"accepted": len(accepted), "stored": stored, "lost": max(0, len(accepted) - stored),
            "recovery_s": round(seconds, 2), "backlog_at_restore": max(0, len(accepted) - before),
            "recovery_events_per_s": round((stored - before) / seconds, 1) if seconds > 0.5 else None}


def count_or_zero(api, kind):
    try:
        return count(api, kind)
    except httpx.HTTPError:
        return 0


def worker_metric(name: str, index: int) -> float:
    return metric(f"http://127.0.0.1:{9111 + index}", name)


def test_worker_crash(api):
    if WORKERS < 2:
        pytest.skip("CONFIGURATION: needs PROCESSING_REPLICAS >= 2")
    kind, events = new_type("fault.worker"), None
    events = make_events(3000, kind)
    accepted = send(api, events[:1000])
    stack.stop("processing", 1, crash=True)
    try:
        # With two workers, detection means the survivor owns every partition.
        partitions = int(config.get("KAFKA_PARTITIONS", "6"))
        detection = wait_for(lambda: sum(worker_metric("aether_assigned_partitions", i)
                                         for i in range(WORKERS) if i != 1) == partitions, 60)
        accepted |= send(api, events[1000:])
        result = drain(api, kind, accepted)
    finally:
        stack.start("processing", 1)
    record("worker_crash", detection_s=round(detection, 2), **result)
    assert result["lost"] == 0


def test_ingestion_outage(api):
    replicas = int(config.get("INGESTION_REPLICAS", "1"))
    kind = new_type("fault.ingestion")
    events = make_events(500, kind)
    accepted = send(api, events[:100])
    try:
        for i in range(replicas):
            stack.stop("ingestion", i, crash=True)
        detection = wait_for(lambda: api.post("/v1/events", json=events[100]).status_code >= 500, 30)
    finally:
        for i in range(replicas):
            stack.start("ingestion", i)
    # The client retries the same IDs, which is safe.
    restored = wait_for(lambda: len(send(api, events[100:101])) == 1, 60)
    accepted |= send(api, events[100:])
    result = drain(api, kind, accepted)
    record("ingestion_outage", detection_s=round(detection, 2), accepting_again_s=round(restored, 2), **result)
    assert result["lost"] == 0 and result["stored"] == 500


def test_duplicate_events(api):
    kind = new_type("fault.dup")
    events = make_events(1000, kind)
    before = sum(worker_metric("aether_events_duplicate_total", i) for i in range(WORKERS))
    for _ in range(3):
        send(api, events)
    result = drain(api, kind, {e["event_id"] for e in events})
    time.sleep(3)  # let redeliveries reach the workers
    skipped = sum(worker_metric("aether_events_duplicate_total", i) for i in range(WORKERS)) - before
    record("duplicates", deliveries=3000, duplicate_rows=result["stored"] - 1000,
           duplicates_skipped=skipped, **result)
    assert result["stored"] == 1000


def test_overload_is_shed_not_lost(api):
    kind = new_type("fault.overload")
    limit = int(config.get("RATE_LIMIT_PER_MINUTE", "6000"))
    statuses, accepted = {}, set()
    with client("writer") as writer:
        for event in make_events(limit * 2 + 100, kind):
            reply = writer.post("/v1/events", json=event)
            statuses[reply.status_code] = statuses.get(reply.status_code, 0) + 1
            accepted.update(reply.json().get("accepted", []))
            if reply.status_code == 429:
                break
    result = drain(api, kind, accepted)
    record("overload", statuses=statuses, **result)
    assert statuses.get(429) and result["lost"] == 0


def run_command(name: str) -> None:
    subprocess.run(config[name], shell=True, check=True, timeout=120)


def require_commands(prefix: str) -> None:
    if not (config.get(f"{prefix}_STOP_CMD") and config.get(f"{prefix}_START_CMD")):
        pytest.skip(f"INFRASTRUCTURE: set {prefix}_STOP_CMD and {prefix}_START_CMD to run this")


def test_broker_restart(api):
    require_commands("KAFKA")
    kind = new_type("fault.kafka")
    events = make_events(600, kind)
    accepted = send(api, events[:200])
    run_command("KAFKA_STOP_CMD")
    try:
        detection = wait_for(lambda: worker_metric("aether_kafka_up", 0) == 0, 60)
        accepted |= send(api, events[200:300])  # expected to fail
    finally:
        run_command("KAFKA_START_CMD")
    wait_for(lambda: len(send(api, events[300:301])) == 1, 120, 1)
    accepted |= send(api, events[300:])
    result = drain(api, kind, accepted, 180)
    record("broker_restart", detection_s=round(detection, 2), **result)
    assert result["lost"] == 0


def test_database_outage(api):
    require_commands("POSTGRES")
    kind = new_type("fault.postgres")
    events = make_events(1000, kind)
    before = sum(worker_metric("aether_processing_retries_total", i) for i in range(WORKERS))
    run_command("POSTGRES_STOP_CMD")
    try:
        accepted = send(api, events)  # Kafka buffers while the database is down
        detection = wait_for(
            lambda: sum(worker_metric("aether_processing_retries_total", i) for i in range(WORKERS)) > before, 60)
    finally:
        run_command("POSTGRES_START_CMD")
    result = drain(api, kind, accepted, 180)
    record("database_outage", detection_s=round(detection, 2), **result)
    assert result["lost"] == 0


class DelayProxy:
    """TCP proxy that delays every chunk, to add database network latency."""

    def __init__(self, host: str, port: int, delay: float) -> None:
        self.host, self.port, self.delay = host, port, delay
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, daemon=True).start()
        future = asyncio.run_coroutine_threadsafe(asyncio.start_server(self.handle, "127.0.0.1", 0), self.loop)
        self.server = future.result(10)
        self.listen_port = self.server.sockets[0].getsockname()[1]

    async def pipe(self, reader, writer):
        try:
            while data := await reader.read(65536):
                await asyncio.sleep(self.delay)
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    async def handle(self, reader, writer):
        up_reader, up_writer = await asyncio.open_connection(self.host, self.port)
        await asyncio.gather(self.pipe(reader, up_writer), self.pipe(up_reader, writer))

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)


def test_database_latency(api):
    dsns = config["WRITER_SHARD_DSNS"].split(",")
    first = urlsplit(dsns[0])
    proxy = DelayProxy(first.hostname, first.port or 5432, 0.2)
    slow = [urlunsplit(urlsplit(d)._replace(netloc=f"{urlsplit(d).username}:{urlsplit(d).password}"
                                             f"@127.0.0.1:{proxy.listen_port}")) for d in dsns]
    kind = new_type("fault.latency")
    events = make_events(2000, kind)
    try:
        for i in range(WORKERS):
            stack.stop("processing", i)
        for i in range(WORKERS):
            stack.start("processing", i, {"SHARD_DSNS": ",".join(slow)})
        result = drain(api, kind, send(api, events), 180)
    finally:
        for i in range(WORKERS):
            stack.stop("processing", i)
        proxy.close()
        for i in range(WORKERS):
            stack.start("processing", i)
    record("database_latency_200ms", **result)
    assert result["lost"] == 0
