"""HTTP helpers shared by integration, fault and performance code."""

import time
import uuid

import httpx

from scripts import envfile

config = envfile.load()
BASE = f"http://127.0.0.1:{config.get('GATEWAY_PORT', '8080')}"


def client(role: str = "admin") -> httpx.Client:
    return httpx.Client(base_url=BASE, headers={"X-API-Key": config.get(f"API_KEY_{role.upper()}", "")},
                        timeout=20, trust_env=False)


def make_events(n: int, event_type: str, **extra) -> list[dict]:
    return [{"event_id": str(uuid.uuid4()), "event_type": event_type, "source": "test",
             "partition_key": f"key-{i % 97}", "payload": {"i": i}, **extra} for i in range(n)]


def send(api: httpx.Client, events: list[dict], batch: int = 100) -> set[str]:
    """Send events once; return the IDs the platform acknowledged."""
    accepted: set[str] = set()
    for start in range(0, len(events), batch):
        try:
            reply = api.post("/v1/events/batch", json={"events": events[start:start + batch]})
            accepted.update(reply.json().get("accepted", []))
        except (httpx.HTTPError, ValueError):
            pass
    return accepted


def count(api: httpx.Client, event_type: str) -> int:
    reply = api.get("/v1/stats/aggregate", params={"event_type": event_type, "cache": "false"})
    reply.raise_for_status()
    return reply.json()["total"]


def wait_for(check, timeout: float = 60, interval: float = 0.25) -> float:
    """Poll until check() is truthy; return the seconds waited."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            if check():
                return time.monotonic() - start
        except (httpx.HTTPError, KeyError, ValueError):
            pass
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def new_type(prefix: str) -> str:
    return f"{prefix}.{uuid.uuid4().hex[:10]}"


def metric(url: str, name: str) -> float:
    """Sum of all series of one metric from a /metrics endpoint."""
    text = httpx.get(url + "/metrics", timeout=3, trust_env=False).text
    return sum(float(line.rsplit(" ", 1)[1]) for line in text.splitlines()
               if line.startswith((name + " ", name + "{")))
