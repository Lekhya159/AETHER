"""Validation, resilience, security, cache and query logic without any server."""

import asyncio
import uuid

import pytest
from pydantic import ValidationError

from services.api_gateway.security import RateLimiter, role_for
from services.query.cache import QueryCache
from services.query.engine import Filters, decode_cursor, encode_cursor, merge_page
from shared.resilience import CircuitBreaker, CircuitOpenError
from shared.schemas.models import BatchIn, EventIn


class FakeRedis:
    def __init__(self):
        self.data = {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None):
        self.data[key] = value

    async def incr(self, key):
        self.data[key] = int(self.data.get(key, 0)) + 1
        return self.data[key]

    async def expire(self, key, seconds):
        pass


class BrokenRedis:
    async def get(self, key):
        raise ConnectionError()

    incr = get


@pytest.mark.parametrize("bad", [
    {"source": "s"},
    {"event_type": "has space", "source": "s"},
    {"event_type": "a", "source": "s", "payload": [1]},
    {"event_type": "a", "source": "s", "occurred_at": "2026-01-01T00:00:00"},  # no timezone
    {"event_type": "a", "source": "s", "payload": {"x": "a" * 70000}},
    {"event_type": "a", "source": "s", "unknown": 1},
])
def test_invalid_events_are_rejected(bad):
    with pytest.raises(ValidationError):
        EventIn(**bad)


def test_batch_limits():
    with pytest.raises(ValidationError):
        BatchIn(events=[])
    with pytest.raises(ValidationError):
        BatchIn(events=[{"event_type": "a", "source": "s"}] * 501)


def test_circuit_breaker():
    now = [0.0]
    breaker = CircuitBreaker(threshold=2, cooldown=5, clock=lambda: now[0])
    breaker.failure()
    breaker.check()
    breaker.failure()
    with pytest.raises(CircuitOpenError):
        breaker.check()
    now[0] = 6
    breaker.check()  # the probe
    with pytest.raises(CircuitOpenError):
        breaker.check()
    breaker.success()
    assert breaker.state == 0


def test_roles():
    keys = {"writer": "w", "reader": "r"}
    assert role_for("r", keys) == "reader"
    assert role_for("x", keys) is None


def test_rate_limit_and_fail_open():
    async def run():
        limiter = RateLimiter(FakeRedis(), 2, clock=lambda: 0)
        assert [await limiter.allow("k") for _ in range(3)] == [True, True, False]
        assert await RateLimiter(BrokenRedis(), 1).allow("k")

    asyncio.run(run())


def test_cache_hit_invalidation_and_outage():
    async def run():
        redis, calls = FakeRedis(), []

        async def load():
            calls.append(1)
            return {"total": len(calls)}

        cache = QueryCache(redis, 30)
        params = {"event_type": "a"}
        assert (await cache.get_or_load("agg", params, load))["total"] == 1
        assert (await cache.get_or_load("agg", params, load))["cache"]["hit"]
        await redis.incr("gen:type:a")  # what a worker does after storing
        assert (await cache.get_or_load("agg", params, load))["total"] == 2
        assert (await QueryCache(BrokenRedis(), 30).get_or_load("agg", params, load))["total"] == 3

    asyncio.run(run())


def test_cursor_round_trip_and_rejection():
    event_id = str(uuid.uuid4())
    when, parsed = decode_cursor(encode_cursor("2026-01-01T00:00:00+00:00", event_id))
    assert str(parsed) == event_id and when.year == 2026
    with pytest.raises(ValueError):
        decode_cursor("nonsense")


def test_merge_across_shards():
    rows = [{"event_id": str(uuid.UUID(int=i)), "occurred_at": f"2026-01-01T00:00:0{i}+00:00"} for i in (1, 3, 2)]
    page = merge_page(rows, 2)
    assert [r["occurred_at"][-7] for r in page["events"]] == ["3", "2"]
    assert page["next_cursor"]
    assert merge_page(page["events"], 2)["next_cursor"] is None


def test_filter_placeholders_are_numbered():
    clauses, args = Filters(event_type="a", partition_key="k").where()
    assert clauses == ["event_type = $1", "partition_key = $2"] and args == ["a", "k"]
