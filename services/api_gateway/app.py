"""API gateway: authentication, rate limiting, validation and routing."""

import itertools
import json
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import grpc
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from prometheus_client import Gauge
from redis.asyncio import Redis

from services.api_gateway.security import PERMISSIONS, RateLimiter, role_for
from shared import logging as logs
from shared.config import env, env_float, env_int, env_list
from shared.observability import error_response, instrument
from shared.resilience import CircuitBreaker, CircuitOpenError
from shared.schemas.models import BatchIn, EventIn
from shared.schemas.pb import aether_pb2, aether_pb2_grpc

logs.setup("gateway")
TOKEN = env("INTERNAL_TOKEN")
KEYS = {role: env(f"API_KEY_{role.upper()}") for role in PERMISSIONS}
TIMEOUT = env_float("REQUEST_TIMEOUT_SECONDS", 8.0)  # must exceed ingestion's 6 s ack wait
CIRCUIT = Gauge("aether_circuit_state", "0 closed, 1 open, 2 half-open.", ["target"])
breakers = {"ingestion": CircuitBreaker(), "query": CircuitBreaker()}
for name, breaker in breakers.items():
    CIRCUIT.labels(name).set_function(lambda b=breaker: b.state)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # round_robin over every listed address, so ingestion replicas share load.
    channel = grpc.aio.insecure_channel(
        env("INGESTION_TARGET", "ipv4:127.0.0.1:55051"),
        options=[("grpc.lb_policy_name", "round_robin"), ("grpc.max_send_message_length", 40 << 20),
                 ("grpc.max_reconnect_backoff_ms", 2000), ("grpc.dns_min_time_between_resolutions_ms", 1000)])
    redis = Redis.from_url(env("REDIS_URL"), socket_timeout=0.5, socket_connect_timeout=0.5)
    http = httpx.AsyncClient(timeout=TIMEOUT, trust_env=False)
    # Client-side round robin over query replicas.
    app.state.query_urls = itertools.cycle(env_list("QUERY_URLS"))
    app.state.ingestion = aether_pb2_grpc.IngestionStub(channel)
    app.state.http = http
    app.state.limiter = RateLimiter(redis, env_int("RATE_LIMIT_PER_MINUTE", 6000))
    yield
    await channel.close()
    await http.aclose()
    await redis.aclose()


app = FastAPI(title="AETHER API", version="1.0.0", lifespan=lifespan)
instrument(app, "gateway")


@app.exception_handler(CircuitOpenError)
async def circuit_open(*_):
    return error_response(503, "circuit_open", "downstream service is failing; retry shortly")


def require(permission: str):
    async def check(request: Request, x_api_key: Annotated[str, Header()] = "") -> None:
        role = role_for(x_api_key, KEYS)
        if role is None:
            raise HTTPException(401, "missing or invalid X-API-Key")
        if permission not in PERMISSIONS[role]:
            raise HTTPException(403, f"role '{role}' may not {permission}")
        if role != "admin" and not await request.app.state.limiter.allow(x_api_key):
            raise HTTPException(429, "rate limit exceeded")
    return check


def to_proto(event: EventIn) -> aether_pb2.Event:
    return aether_pb2.Event(
        event_id=str(event.event_id), event_type=event.event_type, source=event.source,
        partition_key=event.partition_key or "",
        occurred_at=event.occurred_at.isoformat() if event.occurred_at else "",
        payload_json=json.dumps(event.payload, separators=(",", ":")))


async def publish(events: list[EventIn], response: Response) -> dict:
    breaker = breakers["ingestion"]
    breaker.check()
    try:
        reply = await app.state.ingestion.Publish(
            aether_pb2.PublishRequest(events=[to_proto(e) for e in events]), timeout=TIMEOUT,
            metadata=(("x-internal-token", TOKEN), ("x-request-id", logs.request_id.get())))
    except grpc.aio.AioRpcError as exc:
        code = exc.code()
        if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
            breaker.success()  # busy is not broken
            raise HTTPException(429, "ingestion is at capacity; retry with backoff") from exc
        if code == grpc.StatusCode.INVALID_ARGUMENT:
            breaker.success()
            raise HTTPException(400, exc.details()) from exc
        breaker.failure()
        status = 504 if code == grpc.StatusCode.DEADLINE_EXCEEDED else 503
        raise HTTPException(status, f"ingestion unavailable ({code.name}); retry with the same event_id") from exc

    accepted = [r.event_id for r in reply.results if r.accepted]
    rejected = [{"event_id": r.event_id, "error": r.error} for r in reply.results if not r.accepted]
    if accepted:
        breaker.success()
        response.status_code = 202
    else:
        breaker.failure()
        response.status_code = 503
    return {"accepted": accepted, "rejected": rejected}


@app.post("/v1/events", status_code=202, dependencies=[Depends(require("ingest"))])
async def ingest(event: EventIn, response: Response):
    return await publish([event], response)


@app.post("/v1/events/batch", status_code=202, dependencies=[Depends(require("ingest"))])
async def ingest_batch(batch: BatchIn, response: Response):
    return await publish(batch.events, response)


async def forward(path: str, request: Request) -> Response:
    breaker = breakers["query"]
    breaker.check()
    headers = {"x-internal-token": TOKEN, "x-request-id": logs.request_id.get()}
    for attempt in (0, 1):  # reads are idempotent: one retry on connection failure
        try:
            # The retry goes to the next replica.
            reply = await app.state.http.get(next(app.state.query_urls) + path,
                                             params=request.query_params, headers=headers)
            break
        except httpx.ConnectError as exc:
            if attempt:
                breaker.failure()
                raise HTTPException(503, "query service unavailable") from exc
        except httpx.TimeoutException as exc:
            breaker.failure()
            raise HTTPException(504, "query timed out") from exc
        except httpx.HTTPError as exc:
            breaker.failure()
            raise HTTPException(503, "query service unavailable") from exc
    # A 503 for a down shard is the database's fault, not the query service's.
    breaker.failure() if reply.status_code == 500 else breaker.success()
    return Response(reply.content, reply.status_code, media_type="application/json")


@app.get("/v1/events", dependencies=[Depends(require("query"))])
async def list_events(request: Request):
    """Filters: event_type, source, partition_key, start, end, limit, cursor, cache, allow_partial."""
    return await forward("/internal/events", request)


@app.get("/v1/events/{event_id}", dependencies=[Depends(require("query"))])
async def get_event(event_id: UUID, request: Request):
    return await forward(f"/internal/events/{event_id}", request)


@app.get("/v1/events/{event_id}/status", dependencies=[Depends(require("query"))])
async def event_status(event_id: UUID, request: Request):
    return await forward(f"/internal/events/{event_id}/status", request)


@app.get("/v1/stats/aggregate", dependencies=[Depends(require("query"))])
async def aggregate(request: Request):
    """group_by: event_type, minute, hour or day; same filters as /v1/events."""
    return await forward("/internal/aggregate", request)


@app.get("/readyz")
async def readyz():
    open_circuits = [n for n, b in breakers.items() if b.state]
    if open_circuits:
        raise HTTPException(503, f"circuits open: {open_circuits}")
    return {"status": "ready"}
