"""Data behind the UI: service health, metric rates, traffic generation and process control."""

import asyncio
import random
import threading
import time
import uuid
from collections import deque

import httpx
from redis.asyncio import Redis

from scripts import envfile, stack
from services.storage.router import shard_for, virtual_partition

config = envfile.load()
GATEWAY = stack.health_url(config, "gateway", 0)
SHARDS = len(config.get("WRITER_SHARD_DSNS", "a,b").split(","))
api = httpx.AsyncClient(base_url=GATEWAY, headers={"X-API-Key": config.get("API_KEY_ADMIN", "")},
                        timeout=15, trust_env=False)
probe = httpx.AsyncClient(timeout=1.5, trust_env=False)
redis = Redis.from_url(config.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
                       socket_timeout=0.5, socket_connect_timeout=0.5)
_control_lock = threading.Lock()


def instances() -> list[tuple[str, int]]:
    return [(s, i) for s in stack.ORDER for i in range(stack.replicas(config, s))]


def parse(text: str) -> dict[str, float]:
    """Prometheus text to {'name{labels}': value}."""
    values = {}
    for line in text.splitlines():
        if line.startswith("aether_"):
            key, _, value = line.rpartition(" ")
            values[key] = float(value)
    return values


def total(metrics: dict[str, float], name: str, label: str = "") -> float:
    return sum(v for k, v in metrics.items() if (k == name or k.startswith(name + "{")) and label in k)


class Monitor:
    COUNTERS = {
        "published": ("aether_events_published_total", ""),
        "stored": ("aether_events_processed_total", ""),
        "duplicates": ("aether_events_duplicate_total", ""),
        "dead_lettered": ("aether_events_dead_lettered_total", ""),
        "retries": ("aether_processing_retries_total", ""),
        "cache_hits": ("aether_cache_requests_total", 'result="hit"'),
    }

    def __init__(self) -> None:
        self.up: dict[tuple[str, int], bool] = {}
        self.infra = {"kafka": None, "redis": None, "postgres": None}  # None means unknown
        self.totals = dict.fromkeys(self.COUNTERS, 0.0)
        self.lag = 0.0
        self.history: deque = deque(maxlen=120)  # (clock, published/s, stored/s, lag)
        self._previous: dict = {}
        self._last = time.monotonic()

    async def _scrape(self, instance) -> tuple[tuple, dict | None]:
        try:
            reply = await probe.get(stack.health_url(config, *instance) + "/metrics")
            reply.raise_for_status()
            return instance, parse(reply.text)
        except httpx.HTTPError:
            return instance, None

    async def tick(self) -> None:
        scraped = await asyncio.gather(*(self._scrape(i) for i in instances()))
        now = time.monotonic()
        elapsed, self._last = max(now - self._last, 0.001), now
        rates, lag, kafka = dict.fromkeys(self.COUNTERS, 0.0), 0.0, []
        for instance, metrics in scraped:
            self.up[instance] = metrics is not None
            if metrics is None:
                self._previous.pop(instance, None)
                continue
            current = {n: total(metrics, *spec) for n, spec in self.COUNTERS.items()}
            previous = self._previous.get(instance)
            if previous:  # a restarted process starts again from zero
                for name, value in current.items():
                    delta = value - previous[name] if value >= previous[name] else value
                    rates[name] += delta
            self._previous[instance] = current
            if instance[0] == "processing":
                lag += total(metrics, "aether_consumer_lag")
                kafka.append(total(metrics, "aether_kafka_up"))
        for name, delta in rates.items():
            self.totals[name] += delta
        self.lag = lag
        self.infra["kafka"] = bool(max(kafka)) if kafka else None
        try:
            self.infra["redis"] = bool(await redis.ping())
        except Exception:
            self.infra["redis"] = False
        try:
            self.infra["postgres"] = (await probe.get(stack.health_url(config, "query", 0) + "/readyz")).is_success
        except httpx.HTTPError:
            self.infra["postgres"] = None
        self.history.append((time.strftime("%H:%M:%S"), round(rates["published"] / elapsed, 1),
                             round(rates["stored"] / elapsed, 1), lag))

    def health(self, service: str) -> str:
        states = [ok for (s, _), ok in self.up.items() if s == service]
        if not states:
            return "unknown"
        return "up" if all(states) else "partial" if any(states) else "down"

class Traffic:
    """Sends real events through the gateway at a chosen rate."""

    def __init__(self) -> None:
        self.running, self.rate, self.duplicates, self.poison = False, 50, 0, 0
        self.sent = self.accepted = self.failed = 0
        self.last_error = ""
        self._recent: deque = deque(maxlen=500)

    def _event(self) -> dict:
        if self._recent and random.random() * 100 < self.duplicates:
            return random.choice(self._recent)
        bad = random.random() * 100 < self.poison
        event = {"event_id": str(uuid.uuid4()), "event_type": "sim.order", "source": "simulator",
                 "partition_key": f"customer-{random.randrange(200)}",
                 "payload": {"x": "\u0000"} if bad else {"amount": random.randrange(1, 1000)}}
        self._recent.append(event)
        return event

    async def run(self) -> None:
        while True:
            began = time.monotonic()
            if self.running:
                events = [self._event() for _ in range(min(500, max(1, int(self.rate / 2))))]
                self.sent += len(events)
                try:
                    reply = await api.post("/v1/events/batch", json={"events": events})
                    accepted = len(reply.json().get("accepted", []))
                    self.accepted += accepted
                    self.failed += len(events) - accepted
                    self.last_error = "" if reply.is_success else f"HTTP {reply.status_code}: {reply.text[:200]}"
                except (httpx.HTTPError, ValueError) as exc:
                    self.failed += len(events)
                    self.last_error = f"{type(exc).__name__}: gateway not reachable?"
            await asyncio.sleep(max(0.05, 0.5 - (time.monotonic() - began)))


def control(action: str, service: str, index: int) -> str:
    """Start or crash one service process. Blocking: call from a worker thread."""
    with _control_lock:  # stack.py keeps its process list in one file
        try:
            if action == "kill":
                stack.stop(service, index, crash=True)
            else:
                stack.start(service, index)
        except (Exception, SystemExit) as exc:
            return f"failed: {exc}"
    return f"{action} {service}-{index}: done"


async def journey(report) -> None:
    """Send one event and report each step as the platform confirms it."""
    event_id, key = str(uuid.uuid4()), f"customer-{random.randrange(200)}"
    report(f"Event {event_id}")
    report(f"Key {key}: virtual partition {virtual_partition(key)}, shard {shard_for(key, SHARDS)}")
    began = time.monotonic()
    reply = await api.post("/v1/events", json={
        "event_id": event_id, "event_type": "sim.trace", "source": "simulator",
        "partition_key": key, "payload": {}})
    if reply.status_code != 202:
        report(f"Not accepted: HTTP {reply.status_code} {reply.text[:200]}")
        return
    report(f"{(time.monotonic() - began) * 1000:.0f} ms: accepted, Kafka acknowledged it")
    while time.monotonic() - began < 30:
        state = (await api.get(f"/v1/events/{event_id}/status")).json()
        if state.get("status") in ("stored", "dead_lettered"):
            report(f"{(time.monotonic() - began) * 1000:.0f} ms: {state['status']}")
            break
        await asyncio.sleep(0.05)
    else:
        report("Not stored after 30 s. Are the workers and database up?")
        return
    for attempt in ("first", "second"):
        start = time.monotonic()
        result = (await api.get(f"/v1/events/{event_id}")).json()
        hit = result.get("cache", {}).get("hit")
        report(f"{attempt} read: {(time.monotonic() - start) * 1000:.1f} ms, cache {'hit' if hit else 'miss'}")
