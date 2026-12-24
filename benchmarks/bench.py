"""Reproducible benchmarks against a running stack. Results go to results/bench.jsonl.

    python benchmarks/bench.py load    --events 100 1000 10000 100000 --repeats 3
    python benchmarks/bench.py compare --setting WORKER_CONCURRENCY --values 1 8
    python benchmarks/bench.py compare --setting PROCESSING_REPLICAS --values 1 4
    python benchmarks/bench.py compare --setting WORKER_BATCH_SIZE --values 1 50 500
    python benchmarks/bench.py compare --setting KAFKA_PARTITIONS --values 1 6 12
    python benchmarks/bench.py query   --requests 500
    python benchmarks/bench.py index   --rows 100000
"""

import argparse
import asyncio
import json
import platform
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import httpx
import psutil

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts import envfile, stack  # noqa: E402
from tests.client import client, config, count, make_events, new_type, wait_for  # noqa: E402

RECORDED = ("PROCESSING_REPLICAS", "INGESTION_REPLICAS", "QUERY_REPLICAS", "KAFKA_PARTITIONS",
            "WORKER_CONCURRENCY", "WORKER_BATCH_SIZE", "CACHE_TTL_SECONDS")


def percentiles(samples: list[float]) -> dict:
    """Milliseconds: mean, median, p95, p99."""
    ordered = sorted(samples)
    at = lambda q: ordered[min(len(ordered) - 1, int(q * len(ordered)))]
    return {k: round(v * 1000, 2) for k, v in
            {"mean": statistics.fmean(ordered), "median": statistics.median(ordered),
             "p95": at(0.95), "p99": at(0.99)}.items()}


def save(kind: str, data: dict, overrides: dict | None = None) -> None:
    entry = {"time": datetime.now(timezone.utc).isoformat(), "benchmark": kind,
             "host": {"os": platform.platform(), "cpus": psutil.cpu_count(),
                      "ram_gb": round(psutil.virtual_memory().total / 2**30, 1)},
             "settings": {k: (overrides or {}).get(k, config.get(k)) for k in RECORDED}, **data}
    path = envfile.ROOT / "results" / "bench.jsonl"
    path.parent.mkdir(exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    print(json.dumps(entry, indent=2))


class Sampler(threading.Thread):
    """CPU seconds and peak memory of the AETHER service processes."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.done = threading.Event()
        self.processes = {name: psutil.Process(pid) for name, pid in stack.load_state().items()
                          if stack.alive(pid)}
        self.peak = dict.fromkeys(self.processes, 0)

    def cpu(self) -> dict[str, float]:
        result = {}
        for name, process in self.processes.items():
            try:
                times = process.cpu_times()
                result[name] = times.user + times.system
            except psutil.NoSuchProcess:
                pass
        return result

    def run(self) -> None:
        while not self.done.wait(0.2):
            for name, process in self.processes.items():
                try:
                    self.peak[name] = max(self.peak[name], process.memory_info().rss)
                except psutil.NoSuchProcess:
                    pass

    def __enter__(self):
        self.began, self.before = time.monotonic(), self.cpu()
        self.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.join()
        wall, after = time.monotonic() - self.began, self.cpu()
        self.usage = {name: {"cpu_percent": round(100 * (after[name] - self.before[name]) / wall, 1),
                             "peak_rss_mb": round(self.peak[name] / 2**20, 1)} for name in after}


async def stored_timings(kind: str) -> list[tuple[datetime, datetime]]:
    rows = []
    for dsn in config["READER_SHARD_DSNS"].split(","):
        connection = await asyncpg.connect(dsn)
        try:
            rows += await connection.fetch(
                "SELECT ingested_at, processed_at FROM events WHERE event_type = $1", kind)
        finally:
            await connection.close()
    return [(r["ingested_at"], r["processed_at"]) for r in rows]


def ingest(total: int, batch: int, concurrency: int) -> tuple[str, dict]:
    kind = new_type("bench")
    events = make_events(total, kind)
    latencies, errors = [], 0

    with client() as api:
        def post(start: int) -> int:
            began = time.perf_counter()
            try:
                accepted = len(api.post("/v1/events/batch",
                                        json={"events": events[start:start + batch]}).json().get("accepted", []))
            except (httpx.HTTPError, ValueError):
                accepted = 0
            latencies.append(time.perf_counter() - began)
            return accepted

        began = time.perf_counter()
        with ThreadPoolExecutor(concurrency) as pool:
            accepted = sum(pool.map(post, range(0, total, batch)))
        sent_seconds = time.perf_counter() - began
        errors = total - accepted
    return kind, {"events": total, "client_batch": batch, "client_concurrency": concurrency,
                  "api_requests_per_s": round(len(latencies) / sent_seconds, 1),
                  "events_accepted_per_s": round(accepted / sent_seconds, 1),
                  "error_rate": round(errors / total, 4), "api_latency_ms": percentiles(latencies),
                  "accepted": accepted}


def processing_stats(kind: str, expected: int) -> dict:
    with client() as api:
        wait_for(lambda: count(api, kind) >= expected, 1800, 1)
    timings = asyncio.run(stored_timings(kind))
    span = (max(p for _, p in timings) - min(p for _, p in timings)).total_seconds()
    return {"processed_per_s": round(len(timings) / span, 1) if span > 0 else None,
            "processing_delay_ms": percentiles([(p - i).total_seconds() for i, p in timings])}


def load(args) -> None:
    for total in args.events:
        for repeat in range(args.repeats):
            with Sampler() as sampler:
                kind, result = ingest(total, args.batch, args.concurrency)
                result |= processing_stats(kind, result["accepted"])
            save("load", {"repeat": repeat, **result, "resources": sampler.usage})


def restart_workers(overrides: dict) -> int:
    for name in list(stack.load_state()):
        service, index = name.rsplit("-", 1)
        if service == "processing":
            stack.stop(service, int(index))
    workers = stack.replicas({**stack.settings(), **overrides}, "processing")
    for index in range(workers):
        stack.start("processing", index, overrides)
    return workers


def compare(args) -> None:
    """Drain a pre-filled topic so that processing, not the client, is measured."""
    try:
        for value in args.values:
            throughput = []
            for repeat in range(args.repeats):
                suffix = f"{args.setting}-{value}-{repeat}-{int(time.time())}".lower()
                overrides = {args.setting: value, "KAFKA_TOPIC": f"bench-{suffix}",
                             "KAFKA_GROUP": f"bench-{suffix}"}
                # Ingestion must publish to the same fresh topic.
                for i in range(int(config.get("INGESTION_REPLICAS", "1"))):
                    stack.stop("ingestion", i)
                restart_workers(overrides)  # creates the topic
                for i in range(int(config.get("INGESTION_REPLICAS", "1"))):
                    stack.start("ingestion", i, overrides)
                for name in list(stack.load_state()):
                    if name.startswith("processing-"):
                        stack.stop("processing", int(name.rsplit("-", 1)[1]))
                kind, result = ingest(args.events, 200, 8)
                restart_workers(overrides)
                with Sampler() as sampler:
                    stats = processing_stats(kind, result["accepted"])
                # Delay is meaningless here: events waited while workers were stopped.
                del stats["processing_delay_ms"]
                if stats["processed_per_s"]:
                    throughput.append(stats["processed_per_s"])
                save("compare", {"setting": args.setting, "value": value, "repeat": repeat,
                                 "events": args.events, **stats, "resources": sampler.usage}, overrides)
            if throughput:
                save("compare_summary", {
                    "setting": args.setting, "value": value, "runs": len(throughput),
                    "mean_processed_per_s": round(statistics.fmean(throughput), 1),
                    "stdev": round(statistics.stdev(throughput), 1) if len(throughput) > 1 else None})
    finally:
        stack.down()
        stack.up()


def query(args) -> None:
    kind, result = ingest(args.events, 200, 8)
    processing_stats(kind, result["accepted"])
    paths = {"aggregate": ("/v1/stats/aggregate", {"group_by": "minute", "event_type": kind}),
             "list": ("/v1/events", {"event_type": kind, "limit": 100})}
    with client() as api:
        for name, (path, params) in paths.items():
            for cached in (False, True):
                samples, hits = [], 0
                for _ in range(args.requests):
                    began = time.perf_counter()
                    reply = api.get(path, params={**params, "cache": str(cached).lower()})
                    reply.raise_for_status()
                    samples.append(time.perf_counter() - began)
                    hits += reply.json()["cache"]["hit"]
                save("query", {"query": name, "cached": cached, "rows_matched": args.events,
                               "requests": args.requests, "cache_hit_ratio": round(hits / args.requests, 3),
                               "latency_ms": percentiles(samples)})


async def index_benchmark(rows: int, repeats: int) -> None:
    """Uses a temporary table, so real data and indexes are untouched."""
    database = urlsplit(config["WRITER_SHARD_DSNS"].split(",")[0]).path
    admin = urlsplit(config["POSTGRES_ADMIN_DSN"])._replace(path=database)
    connection = await asyncpg.connect(urlunsplit(admin))
    try:
        await connection.execute("""CREATE TEMP TABLE bench AS
            SELECT gen_random_uuid() AS event_id, 'type-' || (i % 50) AS event_type,
                   now() - (i || ' seconds')::interval AS occurred_at, repeat('x', 100) AS body
            FROM generate_series(1, %d) AS i""" % rows)
        sql = ("EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM bench WHERE event_type = 'type-7' "
               "ORDER BY occurred_at DESC LIMIT 100")
        strategies = {"none": None, "event_type": "(event_type)", "occurred_at": "(occurred_at DESC)",
                      "event_type_occurred_at": "(event_type, occurred_at DESC)"}
        for name, columns in strategies.items():
            await connection.execute("DROP INDEX IF EXISTS bench_idx")
            if columns:
                await connection.execute(f"CREATE INDEX bench_idx ON bench {columns}")
            await connection.execute("ANALYZE bench")
            samples, plan = [], None
            for _ in range(repeats):
                plan = json.loads(await connection.fetchval(sql))[0]
                samples.append(plan["Execution Time"] / 1000)
            save("index", {"strategy": name, "rows": rows, "repeats": repeats,
                           "top_plan_node": plan["Plan"]["Plans"][0]["Node Type"],
                           "execution_ms": percentiles(samples)})
    finally:
        await connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("load")
    p.add_argument("--events", type=int, nargs="+", default=[100, 1000, 10000])
    p.add_argument("--batch", type=int, default=100)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--repeats", type=int, default=3)
    p = commands.add_parser("compare")
    p.add_argument("--setting", required=True, choices=["WORKER_CONCURRENCY", "PROCESSING_REPLICAS",
                                                        "WORKER_BATCH_SIZE", "KAFKA_PARTITIONS"])
    p.add_argument("--values", nargs="+", required=True)
    p.add_argument("--events", type=int, default=20000)
    p.add_argument("--repeats", type=int, default=3)
    p = commands.add_parser("query")
    p.add_argument("--events", type=int, default=10000)
    p.add_argument("--requests", type=int, default=300)
    p = commands.add_parser("index")
    p.add_argument("--rows", type=int, default=100000)
    p.add_argument("--repeats", type=int, default=10)
    args = parser.parse_args()
    if args.command == "index":
        asyncio.run(index_benchmark(args.rows, args.repeats))
    else:
        {"load": load, "compare": compare, "query": query}[args.command](args)


if __name__ == "__main__":
    main()
