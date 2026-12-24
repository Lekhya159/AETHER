"""Scatter-gather queries across shards with keyset pagination."""

import asyncio
import base64
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg

from services.storage.metrics import DB_LATENCY
from services.storage.router import shard_for

COLUMNS = "event_id, event_type, source, partition_key, occurred_at, ingested_at, processed_at, payload"
BUCKETS = {"minute", "hour", "day"}
log = logging.getLogger("engine")


class ShardUnavailableError(Exception):
    def __init__(self, shards: list[int]) -> None:
        super().__init__(f"shards unavailable: {shards}")
        self.shards = shards


@dataclass
class Filters:
    event_type: str | None = None
    source: str | None = None
    partition_key: str | None = None
    start: datetime | None = None  # inclusive
    end: datetime | None = None    # exclusive

    def where(self) -> tuple[list[str], list[Any]]:
        clauses, args = [], []
        for value, clause in ((self.event_type, "event_type = ${}"), (self.source, "source = ${}"),
                              (self.partition_key, "partition_key = ${}"),
                              (self.start, "occurred_at >= ${}"), (self.end, "occurred_at < ${}")):
            if value is not None:
                args.append(value)
                clauses.append(clause.format(len(args)))
        return clauses, args


def encode_cursor(occurred_at: str, event_id: str) -> str:
    return base64.urlsafe_b64encode(json.dumps([occurred_at, event_id]).encode()).decode()


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        occurred_at, event_id = json.loads(base64.urlsafe_b64decode(cursor.encode()))
        return datetime.fromisoformat(occurred_at), UUID(event_id)
    except Exception as exc:
        raise ValueError("invalid cursor") from exc


def to_dict(row: Any) -> dict:
    event = dict(row)
    event["event_id"] = str(event["event_id"])
    for name in ("occurred_at", "ingested_at", "processed_at"):
        event[name] = event[name].isoformat()
    event["payload"] = json.loads(event["payload"])
    return event


def merge_page(rows: list[dict], limit: int) -> dict:
    """Merge per-shard results (newest first) into one page."""
    rows.sort(key=lambda r: (datetime.fromisoformat(r["occurred_at"]), UUID(r["event_id"])), reverse=True)
    page = rows[:limit]
    cursor = encode_cursor(page[-1]["occurred_at"], page[-1]["event_id"]) if len(rows) > limit else None
    return {"events": page, "next_cursor": cursor}


class QueryEngine:
    def __init__(self, pools: list[Any], timeout: float = 3.0) -> None:
        self.pools, self.timeout = pools, timeout

    async def _fetch(self, shards: list[int], op: str, sql: str, args: list[Any],
                     allow_partial: bool) -> tuple[list[Any], list[int]]:
        async def one(shard: int):
            with DB_LATENCY.labels(str(shard), op).time():
                async with asyncio.timeout(self.timeout):
                    return await self.pools[shard].fetch(sql, *args)

        results = await asyncio.gather(*(one(s) for s in shards), return_exceptions=True)
        rows, failed = [], []
        for shard, result in zip(shards, results):
            if isinstance(result, (OSError, TimeoutError, asyncpg.PostgresConnectionError,
                                   asyncpg.CannotConnectNowError, asyncpg.InterfaceError,
                                   asyncpg.AdminShutdownError)):
                log.warning("shard %s unavailable: %r", shard, result)
                failed.append(shard)
            elif isinstance(result, BaseException):
                raise result
            else:
                rows.extend(result)
        if failed and not allow_partial:
            raise ShardUnavailableError(failed)
        return rows, failed

    def _shards(self, partition_key: str | None = None) -> list[int]:
        if partition_key:  # partition-aware routing: only one shard can match
            return [shard_for(partition_key, len(self.pools))]
        return list(range(len(self.pools)))

    async def get(self, event_id: UUID) -> dict | None:
        rows, failed = await self._fetch(self._shards(), "lookup",
                                         f"SELECT {COLUMNS} FROM events WHERE event_id = $1", [event_id], True)
        if rows:
            return to_dict(rows[0])
        if failed:
            raise ShardUnavailableError(failed)
        return None

    async def list_events(self, filters: Filters, limit: int, cursor: str | None, allow_partial: bool) -> dict:
        clauses, args = filters.where()
        if cursor:
            args.extend(decode_cursor(cursor))
            clauses.append(f"(occurred_at, event_id) < (${len(args) - 1}, ${len(args)})")
        args.append(limit + 1)
        sql = (f"SELECT {COLUMNS} FROM events {'WHERE ' + ' AND '.join(clauses) if clauses else ''} "
               f"ORDER BY occurred_at DESC, event_id DESC LIMIT ${len(args)}")
        rows, failed = await self._fetch(self._shards(filters.partition_key), "list", sql, args, allow_partial)
        return {**merge_page([to_dict(r) for r in rows], limit), "unavailable_shards": failed}

    async def aggregate(self, filters: Filters, group_by: str, allow_partial: bool) -> dict:
        if group_by == "event_type":
            expression = "event_type"
        elif group_by in BUCKETS:  # allow-listed, safe to interpolate
            expression = f"date_trunc('{group_by}', occurred_at, 'UTC')"
        else:
            raise ValueError("group_by must be event_type, minute, hour or day")
        clauses, args = filters.where()
        sql = (f"SELECT {expression} AS bucket, count(*) AS n FROM events "
               f"{'WHERE ' + ' AND '.join(clauses) if clauses else ''} GROUP BY 1")
        rows, failed = await self._fetch(self._shards(filters.partition_key), "aggregate", sql, args, allow_partial)
        counts: dict[str, int] = {}
        for row in rows:
            bucket = row["bucket"]
            name = bucket if isinstance(bucket, str) else bucket.isoformat()
            counts[name] = counts.get(name, 0) + row["n"]
        return {"groups": [{"key": k, "count": v} for k, v in sorted(counts.items())],
                "total": sum(counts.values()), "unavailable_shards": failed}
