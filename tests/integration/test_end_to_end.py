"""Runs against a started stack. Skips only when the gateway is not reachable."""

from concurrent.futures import ThreadPoolExecutor

import grpc
import httpx
import pytest

from shared.schemas.pb import aether_pb2, aether_pb2_grpc
from tests.client import BASE, client, config, count, make_events, new_type, send, wait_for


@pytest.fixture(scope="module", autouse=True)
def stack():
    try:
        httpx.get(BASE + "/healthz", timeout=3, trust_env=False).raise_for_status()
    except httpx.HTTPError:
        pytest.skip("INFRASTRUCTURE: gateway not reachable; run 'python scripts/stack.py up'")


@pytest.fixture(scope="module")
def api():
    with client() as c:
        yield c


def test_event_is_stored_and_queryable(api):
    event = make_events(1, new_type("it.one"))[0]
    assert api.post("/v1/events", json=event).status_code == 202
    wait_for(lambda: api.get(f"/v1/events/{event['event_id']}").status_code == 200, 30)
    stored = api.get(f"/v1/events/{event['event_id']}").json()["event"]
    assert stored["payload"] == event["payload"]


def test_duplicates_are_stored_once(api):
    kind = new_type("it.dup")
    events = make_events(50, kind)
    for _ in range(3):
        assert len(send(api, events)) == 50
    wait_for(lambda: count(api, kind) == 50, 30)


def test_poison_event_is_dead_lettered(api):
    # PostgreSQL cannot store NUL inside jsonb, so this passes validation but fails in storage.
    event = make_events(1, new_type("it.poison"), payload={"x": "\u0000"})[0]
    assert api.post("/v1/events", json=event).status_code == 202
    wait_for(lambda: api.get(f"/v1/events/{event['event_id']}/status").json()["status"] == "dead_lettered", 30)


def test_pagination_returns_everything_once(api):
    kind = new_type("it.page")
    events = make_events(23, kind)
    send(api, events)
    wait_for(lambda: count(api, kind) == 23, 30)
    seen, cursor = [], None
    while True:
        params = {"event_type": kind, "limit": 5, "cache": "false", **({"cursor": cursor} if cursor else {})}
        page = api.get("/v1/events", params=params).json()
        seen += [e["event_id"] for e in page["events"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert sorted(seen) == sorted(e["event_id"] for e in events)


def test_cache_is_used_and_invalidated(api):
    kind = new_type("it.cache")
    send(api, make_events(5, kind))
    wait_for(lambda: count(api, kind) == 5, 30)

    def read():
        return api.get("/v1/stats/aggregate", params={"event_type": kind}).json()

    read()
    assert read()["cache"]["hit"]
    send(api, make_events(5, kind))
    wait_for(lambda: read()["total"] == 10, 15)  # must not wait for the 30 s TTL


def test_authentication_and_roles():
    assert httpx.get(BASE + "/v1/events", trust_env=False).status_code == 401
    with client("writer") as writer:
        assert writer.get("/v1/events").status_code == 403


def test_concurrent_requests(api):
    kind = new_type("it.conc")
    with ThreadPoolExecutor(20) as pool:
        statuses = list(pool.map(lambda e: api.post("/v1/events", json=e).status_code, make_events(200, kind)))
    assert statuses == [202] * 200
    wait_for(lambda: count(api, kind) == 200, 60)


def test_grpc_requires_token_and_reports_per_event(api):
    with grpc.insecure_channel("127.0.0.1:55051") as channel:
        stub = aether_pb2_grpc.IngestionStub(channel)
        request = aether_pb2.PublishRequest(events=[
            aether_pb2.Event(event_type=new_type("it.grpc"), source="test"),
            aether_pb2.Event(event_type="bad type", source="test")])
        with pytest.raises(grpc.RpcError) as error:
            stub.Publish(request, timeout=10)
        assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED
        reply = stub.Publish(request, timeout=10, metadata=[("x-internal-token", config["INTERNAL_TOKEN"])])
        assert [r.accepted for r in reply.results] == [True, False]
