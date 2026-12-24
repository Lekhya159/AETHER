"""AETHER web UI (HTML and CSS only):  python frontend/app.py  -> http://127.0.0.1:8090

Live values refresh by reloading a small frame every 2 s; buttons are plain forms.
It can stop and start services and has no login, so it listens on 127.0.0.1 only.
"""

import asyncio
import sys
from contextlib import asynccontextmanager
from html import escape
from pathlib import Path
from urllib.parse import parse_qs

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402
import uvicorn  # noqa: E402
from fastapi import FastAPI, HTTPException, Request  # noqa: E402
from fastapi.responses import HTMLResponse, RedirectResponse, Response  # noqa: E402

from frontend import live  # noqa: E402

PORT = 8090
ORIGINS = {f"http://127.0.0.1:{PORT}", f"http://localhost:{PORT}"}
monitor, traffic = live.Monitor(), live.Traffic()
messages: list[str] = []  # result of the last button press
trace_log: list[str] = []


async def watch() -> None:
    while True:
        try:
            await monitor.tick()
        except Exception as exc:  # keep the UI alive
            print(f"monitor error: {exc!r}")
        await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(_: FastAPI):
    jobs = [asyncio.create_task(watch()), asyncio.create_task(traffic.run())]
    yield
    for job in jobs:
        job.cancel()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)


def page(body: str, active: str = "", refresh: int = 0) -> HTMLResponse:
    """A full page; pages without a title in `active` are frames (no navigation)."""
    links = (("/", "Live"), ("/simulator", "Simulator"), ("/flows", "Flowcharts"), ("/events", "Events"))
    nav = "" if not active else "<nav><b>AETHER</b>" + "".join(
        f'<a class="{"active" if name == active else ""}" href="{url}">{name}</a>' for url, name in links) + "</nav>"
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    return HTMLResponse(f'<!doctype html><html lang="en"><head><meta charset="utf-8">{meta}<title>AETHER</title>'
                        f'<link rel="stylesheet" href="/style.css"></head><body>{nav}<main>{body}</main></body></html>')


@app.get("/style.css")
async def style():
    return Response((ROOT / "frontend/style.css").read_text(encoding="utf-8"), media_type="text/css")


# ---------------------------------------------------------------- live view

def node(name: str, state: str, detail: str = "") -> str:
    return f'<div class="node {state}">{name}<small>{detail or state}</small></div>'


def chart(history: list) -> str:
    """Server-rendered SVG: published and stored events per second, and queue lag."""
    if len(history) < 2:
        return '<p class="note">Collecting data...</p>'
    rate_top = max(1, max(max(p, s) for _, p, s, _ in history))
    lag_top = max(1, max(row[3] for row in history))
    lines = ""
    for column, color, top in ((1, "#22d3ee", rate_top), (2, "#22c55e", rate_top), (3, "#f59e0b", lag_top)):
        points = " ".join(f"{i * 1000 / (len(history) - 1):.1f},{210 - 200 * row[column] / top:.1f}"
                          for i, row in enumerate(history))
        lines += f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="2" ' \
                 'vector-effect="non-scaling-stroke"/>'
    return (f'<svg viewBox="0 0 1000 220" preserveAspectRatio="none">{lines}</svg>'
            f'<div class="legend"><span style="color:#22d3ee">published/s</span>'
            f'<span style="color:#22c55e">stored/s (peak {rate_top:.0f}/s)</span>'
            f'<span style="color:#f59e0b">queue lag (peak {lag_top:.0f})</span></div>')


@app.get("/live")
async def live_frame():
    cards = "".join(f'<div class="card"><small>{name.replace("_", " ")}</small><div>{int(value):,}</div></div>'
                    for name, value in (*monitor.totals.items(), ("lag", monitor.lag)))
    infra = {name: {True: "up", False: "down", None: "unknown"}[ok] for name, ok in monitor.infra.items()}
    history = list(monitor.history)
    flowing = "flowing" if history and history[-1][1] + history[-1][2] > 0 else ""
    link = f'<div class="link {flowing}"></div>'
    write = link.join((
        node("Client", "up" if traffic.running else "unknown", "sending" if traffic.running else "idle"),
        node("API Gateway", monitor.health("gateway")),
        node("Ingestion", monitor.health("ingestion")),
        node("Kafka", infra["kafka"], f"lag {int(monitor.lag)}"),
        node("Workers", monitor.health("processing")),
        node("PostgreSQL", infra["postgres"], f"{live.SHARDS} shards")))
    read = link.join((node("API Gateway", monitor.health("gateway")), node("Query", monitor.health("query")),
                      node("Redis cache", infra["redis"]), node("PostgreSQL", infra["postgres"])))
    badges = "".join(f'<span class="badge {"up" if monitor.up.get(i) else "down"}">{i[0]}-{i[1]} '
                     f'{"up" if monitor.up.get(i) else "down"}</span>' for i in live.instances())
    body = (f'<div class="cards">{cards}</div>'
            f'<div class="panel"><h2>Write path</h2><div class="map">{write}</div></div>'
            f'<div class="panel"><h2>Read path</h2><div class="map">{read}</div></div>'
            f'<div class="panel"><h2>Services</h2>{badges}</div>'
            f'<div class="panel"><h2>Throughput and lag</h2>{chart(history)}</div>')
    return page(body, refresh=2)


@app.get("/")
async def home():
    return page('<iframe src="/live" title="live view" style="height:1100px"></iframe>', "Live")


# ---------------------------------------------------------------- simulator

@app.get("/simulator")
async def simulator():
    buttons = "".join(
        f'<form method="post" action="/control" class="row"><span>{service}-{index}</span>'
        f'<input type="hidden" name="service" value="{service}"><input type="hidden" name="index" value="{index}">'
        '<button class="red" name="action" value="kill">Kill</button>'
        '<button class="green" name="action" value="start">Start</button></form>'
        for service, index in live.instances() if service != "gateway")
    fields = "".join(
        f'<label>{text}<br><input type="number" name="{name}" min="{low}" max="{high}" '
        f'value="{getattr(traffic, name)}" required></label>'
        for name, text, low, high in (("rate", "Events per second (target)", 1, 1000),
                                      ("duplicates", "Duplicate %", 0, 100), ("poison", "Bad events %", 0, 20)))
    status = (f"{'RUNNING' if traffic.running else 'STOPPED'}. At page load: sent {traffic.sent:,}, "
              f"accepted {traffic.accepted:,}, not accepted {traffic.failed:,}. {traffic.last_error}")
    trace = f"<pre>{escape(chr(10).join(trace_log))}</pre>" if trace_log else ""
    body = (
        '<div class="grid">'
        f'<div class="panel"><h2>Traffic</h2><p class="note">{escape(status)}</p>'
        f'<form method="post" action="/traffic">{fields}'
        '<button class="green" name="action" value="start">Start / apply</button> '
        '<button class="red" name="action" value="stop">Stop</button></form></div>'
        f'<div class="panel"><h2>Break things</h2>{buttons}<p class="note">{escape(" ".join(messages))}</p>'
        '<p class="note">Stop Kafka, PostgreSQL or Redis yourself and watch the map.</p></div>'
        '<div class="panel"><h2>Follow one event</h2>'
        f'<form method="post" action="/trace"><button>Send and trace</button></form>{trace}</div></div>'
        '<iframe src="/live" title="live view"></iframe>')
    return page(body, "Simulator")


async def form(request: Request) -> dict[str, str]:
    """Read a urlencoded form, refusing posts that another website triggered."""
    if request.headers.get("origin") not in ORIGINS:
        raise HTTPException(403, "cross-origin request refused")
    return {k: v[0] for k, v in parse_qs((await request.body()).decode()).items()}


def back() -> RedirectResponse:
    return RedirectResponse("/simulator", status_code=303)


@app.post("/traffic")
async def set_traffic(request: Request):
    data = await form(request)
    for name, low, high in (("rate", 1, 1000), ("duplicates", 0, 100), ("poison", 0, 20)):
        if data.get(name, "").isdigit():
            setattr(traffic, name, max(low, min(high, int(data[name]))))
    traffic.running = data.get("action") == "start"
    return back()


@app.post("/control")
async def control(request: Request):
    data = await form(request)
    action, service, index = data.get("action"), data.get("service"), data.get("index", "")
    allowed = {(s, str(i)) for s, i in live.instances() if s != "gateway"}
    if action not in ("kill", "start") or (service, index) not in allowed:
        raise HTTPException(400, "unknown action or service")
    messages[:] = [await asyncio.to_thread(live.control, action, service, int(index))]
    return back()


@app.post("/trace")
async def trace_event(request: Request):
    await form(request)
    trace_log.clear()
    try:
        await live.journey(trace_log.append)
    except (httpx.HTTPError, ValueError) as exc:
        trace_log.append(f"Failed: {exc!r}")
    return back()


# ---------------------------------------------------------------- flowcharts

def flow(title: str, *steps) -> str:
    """Each step is text, or (text, kind) or (text, kind, side exit)."""
    boxes = []
    for step in steps:
        text, kind, side = (*((step,) if isinstance(step, str) else step), "", "")[:3]
        exit_note = f'<div class="exit">{side}</div>' if side else ""
        boxes.append(f'<div class="step {kind}">{text}{exit_note}</div>')
    return f'<div class="panel"><h2>{title}</h2><div class="flow">{"<div class=arrow></div>".join(boxes)}</div></div>'


@app.get("/flows")
async def flows():
    charts = (
        flow("Write path",
             "Client sends event",
             ("API key and rate limit OK?", "ask", "No: 401, 403 or 429"),
             ("Schema valid?", "ask", "No: 422"),
             ("Ingestion has capacity?", "ask", "No: 429 backpressure"),
             "Publish to Kafka by partition key",
             ("Broker acknowledged?", "ask", "No: 503, retry with same event_id"),
             ("202 accepted", "done"),
             "A worker stores it later (asynchronous)"),
        flow("Worker processing",
             "Poll records",
             ("Envelope valid?", "ask", "No: dead-letter topic"),
             "Group by shard, make batches",
             ("INSERT ON CONFLICT DO NOTHING", "", "Database down: backoff, circuit breaker, retry"),
             ("Row rejected by database?", "ask", "Yes: isolate it, dead-letter it"),
             "Invalidate cache",
             ("Commit offsets", "done")),
        flow("Read path",
             "Query request",
             ("In Redis?", "ask", "Hit: return cached result"),
             ("partition_key given?", "ask", "Yes: ask one shard only"),
             "Query all shards and merge",
             ("Cache if complete, return", "done")),
        flow("Worker crash recovery",
             "Worker 1 receives records",
             "Inserts them",
             ("Crashes before commit", "fail"),
             "About 10 s later Kafka rebalances",
             "Worker 0 receives the same records",
             ("Duplicates skipped, offsets committed", "done")),
        flow("Partitioning",
             "partition_key",
             "FNV-1a hash",
             "virtual partition (0 to 63)",
             ("shard = virtual partition mod shard count", "done", "Kafka picks its partition separately")),
    )
    return page(f'<div class="grid">{"".join(charts)}</div>', "Flowcharts")


# ---------------------------------------------------------------- events

@app.get("/events")
async def events(event_type: str = ""):
    columns = ("event_type", "partition_key", "occurred_at", "processed_at", "event_id")
    search = (f'<form method="get" class="row"><input type="text" name="event_type" placeholder="event_type" '
              f'value="{escape(event_type)}"><button>Show</button></form>')
    try:
        listing = await live.api.get("/v1/events",
                                     params={"limit": 50, **({"event_type": event_type} if event_type else {})})
        listing.raise_for_status()
        groups = await live.api.get("/v1/stats/aggregate")
        groups.raise_for_status()
    except httpx.HTTPError as exc:
        return page(f'<div class="panel">{search}<p>Query failed: {escape(str(exc))}</p></div>', "Events")
    summary = " | ".join(f"{g['key']}: {g['count']}" for g in groups.json()["groups"][:8])
    head = "".join(f"<th>{c.replace('_', ' ')}</th>" for c in columns)
    rows = "".join("<tr>" + "".join(f"<td>{escape(str(e[c]))}</td>" for c in columns) + "</tr>"
                   for e in listing.json()["events"])
    return page(f'<div class="panel">{search}<p class="note">{escape(summary)}</p>'
                f"<table><tr>{head}</tr>{rows}</table></div>", "Events")


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, access_log=False)
