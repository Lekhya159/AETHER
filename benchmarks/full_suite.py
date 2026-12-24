r"""AETHER one-command full-system benchmark suite.

Run from C:\AETHER:
    .\.venv\Scripts\python.exe benchmarks\full_suite.py

Default runtime: about 40 minutes (four 2-minute scaling runs, a 2-minute
worker-failure run, and a 30-minute soak test), plus drain/recovery time.

The suite does not reconfigure Kafka, PostgreSQL, Redis, or worker settings.
It deliberately kills processing-1 during one controlled fault phase and
restarts it in a finally block. Keep the machine powered and the stack running.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import envfile, stack  # noqa: E402
from tests.client import client, config, make_events, new_type  # noqa: E402

PYTHON = sys.executable
SUSTAINED = ROOT / "benchmarks" / "sustained.py"
RESULT_DIR = ROOT / "results" / "full_suite"
SUMMARY_PATH = RESULT_DIR / "summary.json"
LAG_RE = re.compile(r'^aether_consumer_lag(?:\{([^}]*)\})?\s+([0-9.eE+-]+)', re.M)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")


def append_jsonl(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(data, separators=(",", ":"), default=str) + "\n")


def stack_preflight() -> dict:
    state = stack.load_state()
    required = ("gateway-0", "ingestion-0", "processing-0", "processing-1", "query-0")
    missing = [name for name in required if name not in state or not stack.alive(state[name])]
    if missing:
        raise RuntimeError("Required AETHER services are not running: " + ", ".join(missing))
    with client("admin") as api:
        response = api.get("/readyz")
        response.raise_for_status()
    return {"services": required, "readyz_status": response.status_code}


def read_prometheus(url: str) -> tuple[dict[str, float], int | None]:
    response = httpx.get(url + "/metrics", timeout=2, trust_env=False)
    response.raise_for_status()
    text = response.text
    lag = {}
    for match in LAG_RE.finditer(text):
        labels, value = match.groups()
        partition_match = re.search(r'partition="([^"]+)"', labels or "")
        key = partition_match.group(1) if partition_match else "unlabelled"
        lag[key] = float(value)
    assigned_match = re.search(r'^aether_assigned_partitions\s+([0-9.eE+-]+)', text, re.M)
    assigned = int(float(assigned_match.group(1))) if assigned_match else None
    return lag, assigned


class KafkaLagSampler(threading.Thread):
    def __init__(self, interval: float = 2.0):
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.samples: list[dict] = []

    def run(self):
        while not self.stop_event.is_set():
            sample = {"timestamp": utc_now(), "workers": {}}
            for index in range(int(config.get("PROCESSING_REPLICAS", "2"))):
                name = f"processing-{index}"
                url = f"http://127.0.0.1:{9111 + index}"
                try:
                    lag, assigned = read_prometheus(url)
                    sample["workers"][name] = {
                        "partition_lag": lag,
                        "total_lag": sum(lag.values()),
                        "assigned_partitions": assigned,
                    }
                except Exception as exc:
                    sample["workers"][name] = {"unavailable": str(exc)}
            self.samples.append(sample)
            self.stop_event.wait(self.interval)

    def finish(self) -> dict:
        self.stop_event.set()
        if self.is_alive():
            self.join(timeout=5)
        group_totals = []
        for sample in self.samples:
            available = [
                worker["total_lag"]
                for worker in sample["workers"].values()
                if "total_lag" in worker
            ]
            if available:
                group_totals.append(sum(available))
        return {
            "samples": len(self.samples),
            "max_observed_group_lag": max(group_totals) if group_totals else None,
            "last_sample": self.samples[-1] if self.samples else None,
            "sample_file": str(RESULT_DIR / "kafka_lag_samples.jsonl"),
        }


def run_sustained(label: str, duration: int, concurrency: int, batch: int,
                  drain_timeout: int, capture_lag: bool = True) -> dict:
    if not SUSTAINED.exists():
        raise FileNotFoundError(f"Missing benchmark runner: {SUSTAINED}")

    sampler = KafkaLagSampler() if capture_lag else None
    if sampler:
        sampler.start()

    log_path = RESULT_DIR / f"{label}.log"
    command = [
        PYTHON, str(SUSTAINED),
        "--duration", str(duration),
        "--window", "60",
        "--concurrency", str(concurrency),
        "--batch", str(batch),
        "--drain-timeout", str(drain_timeout),
    ]
    began = time.monotonic()
    try:
        with log_path.open("w", encoding="utf-8") as log:
            completed = subprocess.run(
                command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                text=True, timeout=duration + drain_timeout + 300,
            )
        if completed.returncode != 0:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise RuntimeError(f"{label} failed (exit {completed.returncode}). Log tail:\n{tail}")
    finally:
        lag_result = sampler.finish() if sampler else None
        if sampler:
            with (RESULT_DIR / "kafka_lag_samples.jsonl").open("a", encoding="utf-8") as f:
                for row in sampler.samples:
                    f.write(json.dumps({"phase": label, **row}) + "\n")

    sustained_path = ROOT / "results" / "sustained.jsonl"
    if not sustained_path.exists():
        raise RuntimeError("sustained.jsonl was not created")
    latest = json.loads(sustained_path.read_text(encoding="utf-8").splitlines()[-1])
    return {
        "phase": label,
        "wall_seconds_including_drain": round(time.monotonic() - began, 2),
        "duration_seconds": duration,
        "concurrency": concurrency,
        "batch_size": batch,
        "benchmark_result": latest,
        "kafka_lag": lag_result,
        "log": str(log_path),
    }


async def count_event_id(event_id: str) -> int:
    total = 0
    for dsn in config["READER_SHARD_DSNS"].split(","):
        conn = await asyncpg.connect(dsn)
        try:
            total += await conn.fetchval(
                "SELECT count(*) FROM events WHERE event_id = $1", event_id
            )
        finally:
            await conn.close()
    return int(total)


def idempotency_test() -> dict:
    event_type = new_type("fullsuite_idempotency")
    event = make_events(1, event_type, source="full-suite-idempotency")[0]
    event_id = event["event_id"]

    with client("admin") as api:
        first = api.post("/v1/events/batch", json={"events": [event]})
        first.raise_for_status()
        second = api.post("/v1/events/batch", json={"events": [event]})
        second.raise_for_status()

        deadline = time.monotonic() + 120
        stored = 0
        while time.monotonic() < deadline:
            stored = asyncio.run(count_event_id(event_id))
            if stored >= 1:
                break
            time.sleep(1)

    return {
        "event_type": event_type,
        "event_id": event_id,
        "first_response": first.json(),
        "second_response": second.json(),
        "database_rows_across_shards": stored,
        "passed": stored == 1,
        "interpretation": (
            "One row across both shards after two submissions."
            if stored == 1 else "Expected exactly one row; inspect DB and API responses."
        ),
    }


def fault_recovery_test(duration: int, concurrency: int, batch: int,
                        drain_timeout: int) -> dict:
    target = "processing-1"
    state = stack.load_state()
    if target not in state or not stack.alive(state[target]):
        raise RuntimeError(f"{target} is not running; refusing fault injection.")

    stopped = False
    outcome: dict[str, Any] = {"target": target, "fault": "forced process-tree kill"}
    try:
        before = stack.load_state().get(target)
        stack.stop("processing", 1, crash=True)
        stopped = True
        outcome["stopped_pid"] = before
        outcome["state_absent_during_fault"] = target not in stack.load_state()

        # Wait until the surviving worker owns every partition, not merely
        # until its metrics endpoint responds.
        partition_count = int(config.get("KAFKA_PARTITIONS", "6"))
        deadline = time.monotonic() + 60
        remaining_lag, remaining_assigned = {}, None
        while time.monotonic() < deadline:
            remaining_lag, remaining_assigned = read_prometheus("http://127.0.0.1:9111")
            if remaining_assigned == partition_count:
                break
            time.sleep(1)
        outcome["remaining_worker_metrics_available"] = True
        outcome["remaining_worker_assigned_partitions"] = remaining_assigned
        outcome["remaining_worker_owned_all_partitions"] = remaining_assigned == partition_count
        outcome["remaining_worker_initial_lag"] = remaining_lag
        if not outcome["remaining_worker_owned_all_partitions"]:
            raise RuntimeError(
                f"surviving worker owns {remaining_assigned}/{partition_count} partitions after 60s"
            )

        outcome["load_during_fault"] = run_sustained(
            "fault_worker1_down", duration, concurrency, batch, drain_timeout,
            capture_lag=True,
        )
    finally:
        if stopped:
            stack.start("processing", 1)
            outcome["worker_restarted"] = True

    # Verify consumer-group rebalance after restart. A live metrics endpoint
    # with zero assigned partitions is not evidence that recovery completed.
    deadline = time.monotonic() + 60
    last_error = None
    outcome["restarted_worker_metrics_available"] = False
    partition_count = int(config.get("KAFKA_PARTITIONS", "6"))
    while time.monotonic() < deadline:
        try:
            lag0, assigned0 = read_prometheus("http://127.0.0.1:9111")
            lag1, assigned1 = read_prometheus("http://127.0.0.1:9112")
            outcome["restarted_worker_metrics_available"] = True
            outcome["restarted_worker_assigned_partitions"] = assigned1
            outcome["restarted_worker_lag"] = lag1
            outcome["assigned_partitions_after_restart"] = {
                "processing-0": assigned0, "processing-1": assigned1
            }
            if assigned1 and (assigned0 or 0) + (assigned1 or 0) == partition_count:
                break
        except Exception as exc:
            last_error = str(exc)
        time.sleep(1)
    else:
        outcome["restart_error"] = last_error or "consumer group did not rebalance within 60s"

    assignments = outcome.get("assigned_partitions_after_restart", {})
    outcome["partition_rebalance_confirmed"] = (
        bool(outcome.get("restarted_worker_metrics_available"))
        and bool(assignments.get("processing-1"))
        and sum(value or 0 for value in assignments.values()) == partition_count
    )
    outcome["passed"] = bool(
        outcome.get("worker_restarted")
        and outcome.get("remaining_worker_owned_all_partitions")
        and outcome.get("partition_rebalance_confirmed")
    )
    return outcome


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-duration", type=int, default=120,
                        help="Seconds per concurrency scaling point (default 120)")
    parser.add_argument("--soak-duration", type=int, default=1800,
                        help="Final soak duration in seconds (default 1800)")
    parser.add_argument("--fault-duration", type=int, default=120,
                        help="Load duration while one worker is down (default 120)")
    parser.add_argument("--batch", type=int, default=100)
    parser.add_argument("--drain-timeout", type=int, default=1800)
    parser.add_argument("--skip-fault", action="store_true",
                        help="Skip deliberate worker termination")
    parser.add_argument("--skip-soak", action="store_true",
                        help="Skip 30-minute soak phase")
    args = parser.parse_args()

    if min(args.scale_duration, args.soak_duration, args.fault_duration,
           args.batch, args.drain_timeout) <= 0:
        parser.error("all numeric arguments must be positive")

    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "suite": "AETHER full-system benchmark",
        "started_at": utc_now(),
        "host": {
            "platform": __import__("platform").platform(),
            "logical_cpus": psutil.cpu_count(),
            "ram_gb": round(psutil.virtual_memory().total / (1024 ** 3), 2),
        },
        "phases": [],
        "checks": {},
        "warnings": [
            "Kafka lag is sampled from processing-worker Prometheus gauges; these are committed-offset lag estimates.",
            "This suite does not stop Kafka, PostgreSQL, or Redis.",
            "A passing worker-failure phase does not prove broker/database failure recovery.",
            "Per-process RSS is not total system memory and summed peak RSS is not a simultaneous peak.",
        ],
    }

    print("AETHER FULL-SYSTEM BENCHMARK")
    print("Results:", RESULT_DIR)
    print("Preflight: checking required services and /readyz ...")
    summary["checks"]["preflight"] = stack_preflight()
    print("Preflight PASS")

    print("\nPhase 1: idempotency test")
    summary["checks"]["idempotency"] = idempotency_test()
    print(json.dumps(summary["checks"]["idempotency"], indent=2))
    if not summary["checks"]["idempotency"]["passed"]:
        raise RuntimeError("Idempotency check failed; stopping suite.")

    for concurrency in (8, 16, 32, 64):
        label = f"scale_c{concurrency}"
        print(f"\nPhase: {label} for {args.scale_duration}s")
        result = run_sustained(label, args.scale_duration, concurrency,
                               args.batch, args.drain_timeout)
        summary["phases"].append(result)
        load = result["benchmark_result"]["load"]
        print(f"{label}: {load['accepted_events_per_second']} events/s; "
              f"error_rate={load['event_error_rate']}; "
              f"processed={result['benchmark_result']['drain']['processed_count_from_aggregate_api']}")

    if not args.skip_fault:
        print(f"\nPhase: worker fault injection ({args.fault_duration}s)")
        summary["checks"]["worker_fault_recovery"] = fault_recovery_test(
            args.fault_duration, 8, args.batch, args.drain_timeout
        )
        print(json.dumps(summary["checks"]["worker_fault_recovery"], indent=2))
    else:
        summary["checks"]["worker_fault_recovery"] = {"skipped": True}

    if not args.skip_soak:
        print(f"\nPhase: 30-minute soak ({args.soak_duration}s, concurrency 8)")
        result = run_sustained("soak_30m", args.soak_duration, 8,
                               args.batch, args.drain_timeout)
        summary["phases"].append(result)
        load = result["benchmark_result"]["load"]
        print(f"Soak: {load['accepted_events_per_second']} events/s; "
              f"error_rate={load['event_error_rate']}; "
              f"processed={result['benchmark_result']['drain']['processed_count_from_aggregate_api']}")
    else:
        summary["checks"]["soak"] = {"skipped": True}

    summary["finished_at"] = utc_now()
    summary["overall_passed"] = (
        summary["checks"]["idempotency"]["passed"]
        and summary["checks"].get("worker_fault_recovery", {}).get("passed", True)
        and all(
            phase["benchmark_result"]["drain"]["completed"]
            and phase["benchmark_result"]["load"]["event_error_rate"] == 0
            for phase in summary["phases"]
        )
    )
    write_json(SUMMARY_PATH, summary)
    print("\n========== FULL SUITE SUMMARY ==========")
    print(json.dumps({
        "overall_passed": summary["overall_passed"],
        "phases": [
            {
                "phase": p["phase"],
                "concurrency": p["concurrency"],
                "duration_seconds": p["duration_seconds"],
                "accepted_events_per_second": p["benchmark_result"]["load"]["accepted_events_per_second"],
                "event_error_rate": p["benchmark_result"]["load"]["event_error_rate"],
                "api_window_p99_ms": [
                    w["api_latency_ms"]["p99"]
                    for w in p["benchmark_result"]["load"]["windows"]
                ],
                "drain_completed": p["benchmark_result"]["drain"]["completed"],
                "kafka_max_observed_group_lag": p["kafka_lag"]["max_observed_group_lag"]
                    if p.get("kafka_lag") else None,
            }
            for p in summary["phases"]
        ],
        "idempotency_passed": summary["checks"]["idempotency"]["passed"],
        "worker_fault_recovery": summary["checks"].get("worker_fault_recovery"),
        "summary_file": str(SUMMARY_PATH),
    }, indent=2))
    print("\nFull report:", SUMMARY_PATH)
    return 0 if summary["overall_passed"] else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("\nInterrupted by user. If processing-1 was stopped, inspect stack status and restart it.")
        raise SystemExit(130)
    except Exception:
        RESULT_DIR.mkdir(parents=True, exist_ok=True)
        (RESULT_DIR / "failure.txt").write_text(traceback.format_exc(), encoding="utf-8")
        print(traceback.format_exc(), file=sys.stderr)
        raise SystemExit(1)
