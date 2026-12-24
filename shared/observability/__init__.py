"""Metrics, tracing, correlation IDs and structured errors for FastAPI apps."""

import logging
import time
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.exceptions import HTTPException

from shared.logging import request_id
from shared.observability import resources  # noqa: F401  (registers CPU and memory gauges)
from shared.observability.tracing import setup_tracing

REQUESTS = Counter("aether_http_requests_total", "HTTP requests.", ["service", "route", "method", "status"])
LATENCY = Histogram("aether_http_request_duration_seconds", "HTTP request latency.", ["service", "route"])
log = logging.getLogger("http")


def error_response(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message, "request_id": request_id.get()}}, status)


def instrument(app: FastAPI, service: str) -> None:
    @app.middleware("http")
    async def observe(request: Request, call_next):
        incoming = request.headers.get("x-request-id", "")
        request_id.set(incoming if 0 < len(incoming) <= 64 and incoming.isprintable() and incoming.isascii()
                       else uuid.uuid4().hex)
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            log.exception("unhandled error")
            response = error_response(500, "internal_error", "internal server error")
        route = getattr(request.scope.get("route"), "path", "unmatched")  # bounded label values
        LATENCY.labels(service, route).observe(time.perf_counter() - start)
        REQUESTS.labels(service, route, request.method, response.status_code).inc()
        response.headers["x-request-id"] = request_id.get()
        return response

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException):
        return error_response(exc.status_code, "request_failed", str(exc.detail))

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, exc: RequestValidationError):
        detail = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()[:10])
        return error_response(422, "validation_error", detail)

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    if setup_tracing(service):
        _instrument_tracing(app)


def _instrument_tracing(app: FastAPI) -> None:
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.grpc import GrpcAioInstrumentorClient
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,readyz,metrics")
    GrpcAioInstrumentorClient().instrument()
    HTTPXClientInstrumentor().instrument()
