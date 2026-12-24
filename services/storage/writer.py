"""Batched idempotent inserts, one asyncpg pool per shard."""

from datetime import datetime

import asyncpg

from services.storage.router import virtual_partition

INSERT_SQL = """
INSERT INTO events (event_id, partition_key, vpartition, event_type, source, occurred_at, ingested_at, payload)
SELECT id, key, vp, type, src, occurred, ingested, body::jsonb
FROM unnest($1::uuid[], $2::text[], $3::smallint[], $4::text[], $5::text[],
            $6::timestamptz[], $7::timestamptz[], $8::text[])
     AS t(id, key, vp, type, src, occurred, ingested, body)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_type"""


def is_data_error(exc: Exception) -> bool:
    """The row itself is bad (SQLSTATE 22 or 23), so retrying cannot succeed."""
    return isinstance(exc, (asyncpg.exceptions.DataError, asyncpg.exceptions.IntegrityConstraintViolationError))


class Writer:
    def __init__(self, pools: list, dumps) -> None:
        self.pools, self.dumps = pools, dumps

    @property
    def shards(self) -> int:
        return len(self.pools)

    async def insert_batch(self, shard: int, events: list[dict]) -> int:
        """Insert in one transaction; return rows added. Stored events are skipped."""
        columns = (
            [e["event_id"] for e in events],
            [e["partition_key"] for e in events],
            [virtual_partition(e["partition_key"]) for e in events],
            [e["event_type"] for e in events],
            [e["source"] for e in events],
            [datetime.fromisoformat(e["occurred_at"]) for e in events],
            [datetime.fromisoformat(e["ingested_at"]) for e in events],
            [self.dumps(e["payload"]) for e in events],
        )
        rows = await self.pools[shard].fetch(INSERT_SQL, *columns, timeout=5)
        return len(rows)
