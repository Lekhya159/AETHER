"""Cache-aside with generation-based invalidation.

Workers increment gen:all and gen:type:<t> after storing events. The generation
is part of each cache key, so a write makes older entries unreachable (they then
expire by TTL). If Redis is unavailable, queries go straight to the database.
"""

import hashlib
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from typing import Any

from prometheus_client import Counter

CACHE = Counter("aether_cache_requests_total", "Cache lookups.", ["result"])
log = logging.getLogger("cache")


class QueryCache:
    def __init__(self, redis: Any, ttl: int) -> None:
        self.redis, self.ttl = redis, ttl

    async def key(self, kind: str, params: dict[str, Any]) -> str:
        event_type = params.get("event_type")
        generation = await self.redis.get(f"gen:type:{event_type}" if event_type else "gen:all") or "0"
        digest = hashlib.sha256(json.dumps(params, sort_keys=True, default=str).encode()).hexdigest()
        return f"q:{kind}:{generation}:{digest}"

    async def get_or_load(self, kind: str, params: dict[str, Any],
                          load: Callable[[], Awaitable[dict]], *, use_cache: bool = True,
                          immutable: bool = False, cacheable: Callable[[dict], bool] = lambda _: True) -> dict:
        key = None
        if use_cache:
            try:
                # Stored events never change, so lookups by ID need no generation.
                key = f"ev:{params['event_id']}" if immutable else await self.key(kind, params)
                hit = await self.redis.get(key)
                if hit:
                    CACHE.labels("hit").inc()
                    entry = json.loads(hit)
                    return {**entry["value"], "cache": {"hit": True, "cached_at": entry["cached_at"]}}
                CACHE.labels("miss").inc()
            except Exception as exc:  # the cache must never fail a query
                CACHE.labels("error").inc()
                log.warning("cache read failed: %s", exc)
                key = None
        else:
            CACHE.labels("bypass").inc()

        value = await load()
        if key and cacheable(value):
            entry = {"value": value, "cached_at": datetime.now(timezone.utc).isoformat()}
            try:
                await self.redis.set(key, json.dumps(entry, default=str), ex=self.ttl)
            except Exception as exc:
                log.warning("cache write failed: %s", exc)
        return {**value, "cache": {"hit": False}}
