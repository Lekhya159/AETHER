"""Idempotency, retry, dead-letter, ingestion and envelope logic with fakes."""

import asyncio
import json
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from services.ingestion.app import Inflight
from services.processing.processor import Processor
from shared.schemas import envelope

NOW = datetime.now(timezone.utc)


class BadRow(Exception):
    pass


class FakeWriter:
    shards = 2

    def __init__(self, failures: int = 0, poison: str = "") -> None:
        self.rows, self.failures, self.poison = set(), failures, poison

    async def insert_batch(self, shard, events):
        if self.failures:
            self.failures -= 1
            raise ConnectionError("refused")
        if any(e["source"] == self.poison for e in events):
            raise BadRow()
        new = {e["event_id"] for e in events} - self.rows
        self.rows |= new
        return len(new)


def make(source="a", **changes):
    fields = dict(event_id=str(uuid.uuid4()), event_type="t", source=source, partition_key="",
                  occurred_at="", payload_json="{}", strategy="source", now=NOW)
    return envelope.build(**{**fields, **changes})


def record(source):
    return SimpleNamespace(value=json.dumps(make(source)).encode(), partition=0, offset=0)


def processor(writer, dead):
    async def dead_letter(_, reason):
        dead.append(reason)

    async def stored(_):
        pass

    return Processor(writer, dead_letter, stored, lambda e: isinstance(e, BadRow),
                     batch_size=10, backoff_base=0.001, backoff_max=0.004)


def test_redelivery_is_idempotent():
    async def run():
        writer, records = FakeWriter(), [record("a"), record("b")]
        p = processor(writer, [])
        for _ in range(3):
            await p.process(records)
        assert len(writer.rows) == 2

    asyncio.run(run())


def test_transient_failures_are_retried():
    async def run():
        writer, dead = FakeWriter(failures=5), []
        await processor(writer, dead).process([record("a")])
        assert len(writer.rows) == 1 and not dead

    asyncio.run(run())


def test_poison_records_are_isolated():
    async def run():
        writer, dead = FakeWriter(poison="bad"), []
        broken = SimpleNamespace(value=b"not json", partition=0, offset=0)
        await processor(writer, dead).process([record("good"), record("bad"), broken, record("good2")])
        assert len(writer.rows) == 2 and len(dead) == 2

    asyncio.run(run())


def test_outage_never_completes_and_never_dead_letters():
    async def run():
        dead = []
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await processor(FakeWriter(failures=10**9), dead).process([record("a")])
        assert not dead

    asyncio.run(run())


@pytest.mark.parametrize("strategy,expected", [("source", "shop"), ("event_type", "t"), ("partition_key", "c1")])
def test_partition_key_strategy(strategy, expected):
    assert make("shop", partition_key="c1", strategy=strategy)["partition_key"] == expected


@pytest.mark.parametrize("changes", [{"event_id": "1"}, {"event_type": "has space"}, {"payload_json": "[1]"},
                                     {"payload_json": "{"}, {"occurred_at": "yesterday"}])
def test_invalid_envelopes(changes):
    with pytest.raises(ValueError):
        make(**changes)


def test_backpressure_reservation():
    inflight = Inflight(3)
    assert inflight.reserve(2) and not inflight.reserve(2)
    inflight.release(2)
    assert inflight.reserve(3)
