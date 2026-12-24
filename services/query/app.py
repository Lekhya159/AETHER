"""Query service: read API over the shards. Reached only through the gateway."""

import hmac
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import AwareDatetime
from redis.asyncio import Redis

from services.query.cache import QueryCache
from services.query.engine import Filters, QueryEngine, ShardUnavailableError
from shared import logging as logs
from shared.config import env, env_int, env_list
from shared.observability import error_response, instrument
from shared.schemas.models import NAME_PATTERN

logs.setup("query")
TOKEN = env("INTERNAL_TOKEN")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # min_size=0: the service starts even when a shard is down.
    pools = [await asyncpg.create_pool(dsn, min_size=0, max_size=env_int("DB_POOL_SIZE", 10), timeout=2)
             for dsn in env_list("SHARD_DSNS")]
    redis = Redis.from_url(env("REDIS_URL"), decode_responses=True, socket_timeout=0.5, socket_connect_timeout=0.5)
    app.state.engine = QueryEngine(pools)
    app.state.redis = redis
    app.state.cache = QueryCache(redis, env_int("CACHE_TTL_SECONDS", 30))
    yield
    for pool in pools:
        await pool.close()
    await redis.aclose()


def internal_only(x_internal_token: Annotated[str, Header()] = "") -> None:
    if not hmac.compare_digest(x_internal_token.encode(), TOKEN.encode()):
        raise HTTPException(401, "invalid internal token")


app = FastAPI(title="AETHER Query Service", lifespan=lifespan)
instrument(app, "query")


@app.exception_handler(ShardUnavailableError)
async def shard_down(_, exc: ShardUnavailableError):
    return error_response(503, "shard_unavailable", str(exc))


@app.exception_handler(ValueError)
async def bad_value(_, exc: ValueError):
    return error_response(400, "invalid_request", str(exc))


@app.get("/readyz")
async def readyz():
    for pool in app.state.engine.pools:
        try:
            await pool.fetchval("SELECT 1", timeout=2)
        except Exception as exc:
            raise HTTPException(503, f"database unavailable: {type(exc).__name__}") from exc
    return {"status": "ready"}


Name = Annotated[str | None, Query(pattern=NAME_PATTERN)]


def filters(event_type: Name = None, source: Name = None, partition_key: Name = None,
            start: AwareDatetime | None = None, end: AwareDatetime | None = None) -> Filters:
    return Filters(event_type, source, partition_key, start, end)


@app.get("/internal/events", dependencies=[Depends(internal_only)])
async def list_events(f: Annotated[Filters, Depends(filters)], limit: Annotated[int, Query(ge=1, le=500)] = 50,
                      cursor: str | None = None, cache: bool = True, allow_partial: bool = False):
    params = {**vars(f), "limit": limit, "cursor": cursor, "allow_partial": allow_partial}
    return await app.state.cache.get_or_load(
        "list", params, lambda: app.state.engine.list_events(f, limit, cursor, allow_partial),
        use_cache=cache, cacheable=lambda v: not v["unavailable_shards"])


@app.get("/internal/aggregate", dependencies=[Depends(internal_only)])
async def aggregate(f: Annotated[Filters, Depends(filters)], group_by: str = "event_type",
                    cache: bool = True, allow_partial: bool = False):
    params = {**vars(f), "group_by": group_by, "allow_partial": allow_partial}
    return await app.state.cache.get_or_load(
        "agg", params, lambda: app.state.engine.aggregate(f, group_by, allow_partial),
        use_cache=cache, cacheable=lambda v: not v["unavailable_shards"])


@app.get("/internal/events/{event_id}", dependencies=[Depends(internal_only)])
async def get_event(event_id: UUID, cache: bool = True):
    async def load() -> dict:
        event = await app.state.engine.get(event_id)
        return {"event": event}

    result = await app.state.cache.get_or_load(
        "event", {"event_id": str(event_id)}, load,
        use_cache=cache, immutable=True, cacheable=lambda v: v["event"] is not None)
    if result["event"] is None:
        raise HTTPException(404, "event not found (not yet processed, rejected, or unknown)")
    return result


@app.get("/internal/events/{event_id}/status", dependencies=[Depends(internal_only)])
async def event_status(event_id: UUID):
    if await app.state.engine.get(event_id):
        return {"event_id": str(event_id), "status": "stored"}
    reason = await app.state.redis.get(f"status:{event_id}")
    if reason:
        return {"event_id": str(event_id), "status": "dead_lettered", "reason": reason}
    return {"event_id": str(event_id), "status": "unknown"}
