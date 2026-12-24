"""API-key authentication, roles and a Redis-backed rate limit."""

import hashlib
import hmac
import logging
import time
from typing import Any

from prometheus_client import Counter

RATE_LIMITED = Counter("aether_rate_limited_total", "Requests refused by the rate limiter.")
log = logging.getLogger("security")

PERMISSIONS = {"writer": {"ingest"}, "reader": {"query"}, "admin": {"ingest", "query"}}


def role_for(api_key: str, keys: dict[str, str]) -> str | None:
    found = None
    for role, expected in keys.items():  # compare all keys: constant work
        if hmac.compare_digest(api_key.encode(), expected.encode()):
            found = role
    return found


class RateLimiter:
    """Fixed one-minute window shared by all gateway replicas.

    A client can send up to twice the limit across a window boundary. If Redis is
    down the limiter lets requests through, to keep the platform available.
    """

    def __init__(self, redis: Any, per_minute: int, clock=time.time) -> None:
        self.redis, self.per_minute, self.clock = redis, per_minute, clock

    async def allow(self, api_key: str) -> bool:
        identity = hashlib.sha256(api_key.encode()).hexdigest()[:16]
        key = f"rl:{identity}:{int(self.clock() // 60)}"
        try:
            count = await self.redis.incr(key)
            if count == 1:
                await self.redis.expire(key, 120)
        except Exception as exc:
            log.warning("rate limiter unavailable, allowing request: %s", exc)
            return True
        if count > self.per_minute:
            RATE_LIMITED.inc()
            return False
        return True
