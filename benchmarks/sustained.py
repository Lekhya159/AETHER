r"""Five-minute sustained-load benchmark for a running AETHER stack.

Run from the repository root:
    .venv\Scripts\python.exe benchmarks\sustained.py
    .venv\Scripts\python.exe benchmarks\sustained.py --duration 300 --concurrency 8 --batch 100

The runner streams batches (bounded memory), records one-minute windows, waits for
accepted events to finish processing, and appends JSONL results to results/sustained.jsonl.
It does not start, stop, or reconfigure services.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
import httpx
import psutil

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts import envfile, stack
from tests.client import client, config, count, make_events, new_type

ROOT = envfile.ROOT
RESULT_PATH = ROOT / "results" / "sustained.jsonl"


def percentile_summary(samples: list[float]) -> dict:
    """Summarize seconds as milliseconds; samples are per-request durations."""
    if not samples:
        return {"count": 0, "mean": None, "median": None, "p95": None, "p99": None}
    ordered = sorted(samples)

    def at(q: float) -> float:
        # Nearest-rank percentile, 1-indexed.
        index = max(0, min(len(ordered) - 1, int((q * len(ordered) + 0.999999)) - 1))
        return ordered[index] * 1000

    return {
        "count": len(ordered),
        "mean": round(statistics.fmean(ordered) * 1000, 2),
        "median": round(statistics.median(ordered) * 1000, 2),
        "p95": round(at(0.95), 2),
        "p99": round(at(0.99), 2),
    }



class ProcessSampler(threading.Thread):
    """Measure actual AETHER service workers, not launcher processes."""

    SERVICE_MODULES = {
        "processing": "services.processing.app",
        "query": "services.query.app",
        "gateway": "services.api_gateway.app",
        "ingestion": "services.ingestion.app",
    }

    def __init__(self, interval: float = 0.5):
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.processes: dict[str, dict[int, psutil.Process]] = {}
        self.cpu_start: dict[str, dict[int, float]] = {}
        self.peak_rss: dict[str, int] = {}
        self.started_at = 0.0
        self.usage: dict[str, dict] = {}

        for name in stack.load_state():
            self.processes[name] = {}
            self.cpu_start[name] = {}
            self.peak_rss[name] = 0

    def _discover(self, name: str) -> None:
        """Find matching service workers below the recorded launcher PID."""
        try:
            launcher_pid = stack.load_state().get(name)
            if launcher_pid is None:
                return

            launcher = psutil.Process(int(launcher_pid))
            descendants = launcher.children(recursive=True)
            module = next(
                (value for key, value in self.SERVICE_MODULES.items()
                 if name.startswith(key + "-")),
                None,
            )

            matches = []
            for proc in descendants:
                try:
                    command = " ".join(proc.cmdline())
                    if module and module in command:
                        matches.append(proc)
                except psutil.Error:
                    continue

            # Fall back to the recorded PID only if no matching child exists.
            if not matches:
                matches = [launcher]

            for proc in matches:
                if proc.pid not in self.processes[name]:
                    try:
                        cpu = proc.cpu_times()
                        self.cpu_start[name][proc.pid] = cpu.user + cpu.system
                        self.processes[name][proc.pid] = proc
                        self.peak_rss[name] += proc.memory_info().rss
                    except psutil.Error:
                        continue

        except (psutil.Error, TypeError, ValueError):
            pass

    def _sample(self) -> None:
        for name in self.processes:
            self._discover(name)

            current_rss = 0
            for pid, proc in list(self.processes[name].items()):
                try:
                    current_rss += proc.memory_info().rss
                except psutil.Error:
                    continue

            self.peak_rss[name] = max(self.peak_rss[name], current_rss)

    def run(self) -> None:
        self.started_at = time.monotonic()
        self._sample()

        while not self.stop_event.wait(self.interval):
            self._sample()

    def finish(self) -> dict:
        self.stop_event.set()
        if self.is_alive():
            self.join()

        self._sample()
        wall = max(time.monotonic() - self.started_at, 1e-9)

        for name, processes in self.processes.items():
            total_cpu = 0.0
            current_rss = 0
            measured_pids = []

            for pid, proc in processes.items():
                try:
                    times = proc.cpu_times()
                    total_cpu += max(
                        0.0,
                        times.user + times.system - self.cpu_start[name].get(pid, 0.0)
                    )
                    current_rss += proc.memory_info().rss
                    measured_pids.append(pid)
                except psutil.Error:
                    continue

            self.peak_rss[name] = max(self.peak_rss[name], current_rss)

            self.usage[name] = {
                "measured_pids": measured_pids,
                "process_count": len(measured_pids),
                "average_cpu_percent_of_one_core": round(
                    total_cpu / wall * 100.0, 2
                ),
                "peak_rss_mb": round(
                    self.peak_rss[name] / (1024 * 1024), 2
                ),
            }

        return self.usage


class WindowBook:
    def __init__(self, duration: int, window_seconds: int, batch_size: int):
        self.lock = threading.Lock()
        self.window_seconds = window_seconds
        self.batch_size = batch_size
        self.windows = [
            {"window": i, "requests": 0, "accepted": 0, "rejected": 0,
             "failed_requests": 0, "http_statuses": {}, "transport_errors": 0,
            "latencies_s": []}
            for i in range((duration + window_seconds - 1) // window_seconds)
        ]

    def record(self, elapsed: float, latency: float, accepted: int, rejected: int,
               failed: bool, status_code: int | None = None, transport_error: bool = False):
        index = min(int(elapsed // self.window_seconds), len(self.windows) - 1)
        with self.lock:
            row = self.windows[index]
            row["requests"] += 1
            row["accepted"] += accepted
            row["rejected"] += rejected
            row["failed_requests"] += int(failed)
            if status_code is not None:
                key = str(status_code)
                row["http_statuses"][key] = row["http_statuses"].get(key, 0) + 1
            row["transport_errors"] += int(transport_error)
            row["latencies_s"].append(latency)

    def snapshot(self) -> list[dict]:
        with self.lock:
            result = []
            for row in self.windows:
                elapsed = self.window_seconds
                latencies = list(row["latencies_s"])
                result.append({
                    "window": row["window"] + 1,
                    "duration_seconds": elapsed,
                    "requests": row["requests"],
                    "accepted": row["accepted"],
                    "rejected": row["rejected"],
                    "failed_requests": row["failed_requests"],
                    "http_statuses": dict(row["http_statuses"]),
                    "transport_errors": row["transport_errors"],
                    "accepted_events_per_second": round(row["accepted"] / elapsed, 2),
                    "event_error_rate": round(
                        (row["rejected"] + row["failed_requests"] * self.batch_size) /
                        max(row["accepted"] + row["rejected"] +
                            row["failed_requests"] * self.batch_size, 1), 5
                    ),
                    "api_latency_ms": percentile_summary(latencies),
                })
            return result


def worker(deadline: float, started: float, batch_size: int, book: WindowBook,
           event_type: str, sequence_lock: threading.Lock, sequence: list[int],
           role: str) -> None:
    # Each thread owns its HTTP client; this avoids sharing mutable client state.
    with client(role) as api:
        while time.monotonic() < deadline:
            with sequence_lock:
                start_id = sequence[0]
                sequence[0] += batch_size
            events = make_events(batch_size, event_type, source="sustained-benchmark")
            began = time.perf_counter()
            accepted = rejected = 0
            failed = False
            status_code = None
            transport_error = False
            try:
                response = api.post("/v1/events/batch", json={"events": events})
                status_code = response.status_code
                response.raise_for_status()
                body = response.json()
                accepted = len(body.get("accepted", []))
                rejected = len(body.get("rejected", []))
                # Treat an incomplete acknowledgement as a failed portion of the batch.
                missing = max(0, len(events) - accepted - rejected)
                rejected += missing
            except httpx.HTTPStatusError:
                failed = True
            except (httpx.HTTPError, ValueError, KeyError):
                failed = True
                transport_error = True
            latency = time.perf_counter() - began
            book.record(time.monotonic() - started, latency, accepted, rejected, failed,
                        status_code=status_code, transport_error=transport_error)


async def database_processing_summary(event_type: str) -> dict:
    """Aggregate processing-delay percentiles in PostgreSQL without loading rows."""
    summaries = []
    for dsn in config["READER_SHARD_DSNS"].split(","):
        conn = await asyncpg.connect(dsn)
        try:
            row = await conn.fetchrow(
                """
                SELECT count(*) AS processed,
                       percentile_cont(0.50) WITHIN GROUP
                           (ORDER BY EXTRACT(EPOCH FROM processed_at - ingested_at)) AS p50,
                       percentile_cont(0.95) WITHIN GROUP
                           (ORDER BY EXTRACT(EPOCH FROM processed_at - ingested_at)) AS p95,
                       percentile_cont(0.99) WITHIN GROUP
                           (ORDER BY EXTRACT(EPOCH FROM processed_at - ingested_at)) AS p99,
                       avg(EXTRACT(EPOCH FROM processed_at - ingested_at)) AS mean_delay
                FROM events
                WHERE event_type = $1 AND processed_at IS NOT NULL
                """,
                event_type,
            )
            summaries.append(dict(row))
        finally:
            await conn.close()

    # Percentiles across shards must be calculated over the combined sample.
    # Re-run a compact aggregate query through each shard and merge delay samples
    # only if the dataset is small; for sustained tests, report shard-weighted
    # aggregate counts/means and per-shard percentiles explicitly.
    total = sum(int(x["processed"] or 0) for x in summaries)
    weighted_mean = (
        sum(float(x["mean_delay"] or 0) * int(x["processed"] or 0) for x in summaries) / total
        if total else None
    )
    return {
        "processed_events": total,
        "mean_processing_delay_ms_weighted": round(weighted_mean * 1000, 2) if weighted_mean is not None else None,
        "per_shard_delay_ms": [
            {
                "processed": int(x["processed"] or 0),
                "p50": round(float(x["p50"]) * 1000, 2) if x["p50"] is not None else None,
                "p95": round(float(x["p95"]) * 1000, 2) if x["p95"] is not None else None,
                "p99": round(float(x["p99"]) * 1000, 2) if x["p99"] is not None else None,
            }
            for x in summaries
        ],
    }


def save_result(result: dict) -> None:
    RESULT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with RESULT_PATH.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(result, separators=(",", ":")) + "\n")


def run(args) -> None:
    # Validate the stack before generating any load.
    with client("admin") as api:
        ready = api.get("/readyz")
        ready.raise_for_status()

    event_type = new_type("sustained")
    book = WindowBook(args.duration, args.window, args.batch)
    sequence_lock = threading.Lock()
    sequence = [0]
    sampler = ProcessSampler()
    sampler.start()

    started = time.monotonic()
    deadline = started + args.duration
    print(f"Starting {args.duration}s sustained test; type={event_type}")
    try:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [
                pool.submit(worker, deadline, started, args.batch, book, event_type,
                            sequence_lock, sequence, "admin")
                for _ in range(args.concurrency)
            ]
            for future in futures:
                future.result()
    finally:
        resource_usage = sampler.finish()

    load_finished = time.monotonic()
    windows = book.snapshot()
    total_accepted = sum(w["accepted"] for w in windows)
    total_rejected = sum(w["rejected"] for w in windows)
    total_failed = sum(w["failed_requests"] for w in windows)
    total_requests = sum(w["requests"] for w in windows)
    elapsed = load_finished - started

    print(f"Load phase finished: accepted={total_accepted:,}; waiting for processing...")
    drain_started = time.monotonic()
    processed_count = 0
    with client("admin") as api:
        end = time.monotonic() + args.drain_timeout
        while time.monotonic() < end:
            try:
                processed_count = count(api, event_type)
                if processed_count >= total_accepted:
                    break
            except (httpx.HTTPError, ValueError, KeyError):
                pass
            time.sleep(2)
    drain_seconds = time.monotonic() - drain_started
    drained = processed_count >= total_accepted
    processing = asyncio.run(database_processing_summary(event_type))

    # The final window may be shorter if duration is not a multiple of window.
    # Normalize its rates to its actual observed span.
    if windows:
        actual_last = args.duration - args.window * (len(windows) - 1)
        windows[-1]["duration_seconds"] = actual_last
        windows[-1]["accepted_events_per_second"] = round(
            windows[-1]["accepted"] / max(actual_last, 1), 2
        )

    result = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "benchmark": "sustained_load",
        "event_type": event_type,
        "host": {
            "platform": __import__("platform").platform(),
            "logical_cpus": psutil.cpu_count(),
            "ram_gb": round(psutil.virtual_memory().total / (1024 ** 3), 1),
        },
        "configuration": {
            "duration_seconds": args.duration,
            "window_seconds": args.window,
            "client_concurrency": args.concurrency,
            "batch_size": args.batch,
            "processing_replicas": config.get("PROCESSING_REPLICAS", "1"),
            "kafka_partitions": config.get("KAFKA_PARTITIONS", "1"),
            "worker_concurrency": config.get("WORKER_CONCURRENCY", "1"),
            "worker_batch_size": config.get("WORKER_BATCH_SIZE", "1"),
        },
        "load": {
            "actual_seconds": round(elapsed, 2),
            "requests": total_requests,
            "accepted": total_accepted,
            "rejected": total_rejected,
            "failed_requests": total_failed,
            "http_statuses": {
                code: sum(w["http_statuses"].get(code, 0) for w in windows)
                for code in sorted({c for w in windows for c in w["http_statuses"]})
            },
            "transport_errors": sum(w["transport_errors"] for w in windows),
            "accepted_events_per_second": round(total_accepted / max(elapsed, 1e-9), 2),
            "event_error_rate": round(
                (total_rejected + total_failed * args.batch) /
                max(total_accepted + total_rejected + total_failed * args.batch, 1), 5
            ),
            "windows": windows,
        },
        "drain": {
            "completed": drained,
            "processed_count_from_aggregate_api": processed_count,
            "accepted_count": total_accepted,
            "seconds_to_drain": round(drain_seconds, 2),
            "timeout_seconds": args.drain_timeout,
        },
        "processing_database_summary": processing,
        "application_process_resources": resource_usage,
        "notes": [
            "Kafka consumer lag is not directly sampled by this runner; use Kafka consumer-group tooling separately.",
            "CPU is average percent of one logical CPU core for each AETHER application process.",
            "Processing-delay percentiles are reported per PostgreSQL shard, not pooled across shards.",
            "The event error rate counts rejected events plus every event in a failed batch; HTTP success alone is not treated as full batch acceptance.",
        ],
    }
    save_result(result)
    print(json.dumps(result, indent=2))
    print(f"\nSaved: {RESULT_PATH}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=300, help="Load duration in seconds (default: 300)")
    parser.add_argument("--window", type=int, default=60, help="Reporting window in seconds (default: 60)")
    parser.add_argument("--concurrency", type=int, default=8, help="Concurrent client workers (default: 8)")
    parser.add_argument("--batch", type=int, default=100, help="Events per batch request (default: 100)")
    parser.add_argument("--drain-timeout", type=int, default=1800, help="Maximum processing drain wait (default: 1800)")
    args = parser.parse_args()
    if min(args.duration, args.window, args.concurrency, args.batch, args.drain_timeout) <= 0:
        parser.error("all numeric arguments must be positive")
    run(args)


if __name__ == "__main__":
    main()

