"""Runs the AETHER services as local processes.

    python scripts/stack.py up | down | status
    python scripts/stack.py stop processing 1     (graceful)
    python scripts/stack.py kill processing 1     (crash)
    python scripts/stack.py start processing 1

Kafka, PostgreSQL and Redis must already be running.
"""

import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, __file__.rsplit("scripts", 1)[0])
from scripts import envfile  # noqa: E402

ROOT = envfile.ROOT
RUN = ROOT / ".run"
STATE = RUN / "state.json"
WINDOWS = os.name == "nt"
ORDER = ("processing", "ingestion", "query", "gateway")  # processing creates the topics


def settings(overrides: dict[str, str] | None = None) -> dict[str, str]:
    return {**envfile.load(), **(overrides or {})}


def replicas(config: dict[str, str], service: str) -> int:
    return 1 if service == "gateway" else int(config.get(f"{service.upper()}_REPLICAS", "1"))


def health_url(config: dict[str, str], service: str, index: int) -> str:
    port = {"ingestion": 9101 + index, "processing": 9111 + index, "query": 8101 + index,
            "gateway": int(config.get("GATEWAY_PORT", "8080"))}[service]
    return f"http://127.0.0.1:{port}"


def command(config: dict[str, str], service: str, index: int) -> tuple[list[str], dict[str, str]]:
    env = dict(config)
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONUNBUFFERED"] = "1"
    if service == "ingestion":
        env.update(GRPC_ADDR=f"127.0.0.1:{55051 + index}", METRICS_ADDR=f"127.0.0.1:{9101 + index}")
        return [sys.executable, "-m", "services.ingestion.app"], env
    if service == "processing":
        env.update(METRICS_ADDR=f"127.0.0.1:{9111 + index}")
        env.setdefault("SHARD_DSNS", config["WRITER_SHARD_DSNS"])
        return [sys.executable, "-m", "services.processing.app"], env
    if service == "query":
        env["SHARD_DSNS"] = config["READER_SHARD_DSNS"]
        module, port = "services.query.app:app", 8101 + index
    else:
        env["INGESTION_TARGET"] = "ipv4:" + ",".join(
            f"127.0.0.1:{55051 + i}" for i in range(replicas(config, "ingestion")))
        env["QUERY_URLS"] = ",".join(f"http://127.0.0.1:{8101 + i}" for i in range(replicas(config, "query")))
        module, port = "services.api_gateway.app:app", int(config.get("GATEWAY_PORT", "8080"))
    return [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port),
            "--no-access-log"], env


def load_state() -> dict[str, int]:
    return json.loads(STATE.read_text()) if STATE.exists() else {}


def save_state(state: dict[str, int]) -> None:
    RUN.mkdir(exist_ok=True)
    STATE.write_text(json.dumps(state))


def alive(pid: int) -> bool:
    import psutil
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return False


def is_healthy(url: str, service: str) -> bool:
    """Probe the endpoint each service actually serves."""
    endpoint = "/metrics" if service in ("ingestion", "processing") else "/healthz"
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # ignore system proxies
        with opener.open(url + endpoint, timeout=1) as reply:
            return reply.status == 200
    except OSError:
        return False


def start(service: str, index: int = 0, overrides: dict[str, str] | None = None) -> None:
    config = settings(overrides)
    name, state = f"{service}-{index}", load_state()
    if name in state and alive(state[name]):
        return
    argv, env = command(config, service, index)
    (RUN / "logs").mkdir(parents=True, exist_ok=True)
    with open(RUN / "logs" / f"{name}.log", "ab") as log:
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if WINDOWS else 0
        process = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=log, stderr=log,
                                   creationflags=flags, start_new_session=not WINDOWS)
    state[name] = process.pid
    save_state(state)
    url = health_url(config, service, index)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        if is_healthy(url, service):
            print(f"started {name}")
            return
        time.sleep(0.5)
    raise SystemExit(f"{name} did not become healthy; see .run/logs/{name}.log")


def stop(service: str, index: int = 0, crash: bool = False) -> None:
    import psutil
    name, state = f"{service}-{index}", load_state()
    pid = state.pop(name, None)
    save_state(state)
    if pid is None or not alive(pid):
        return
    process = psutil.Process(pid)
    if not crash:
        try:
            # Services handle this, so workers commit and leave the group.
            os.kill(pid, signal.CTRL_BREAK_EVENT if WINDOWS else signal.SIGTERM)
            process.wait(timeout=20)
            print(f"stopped {name}")
            return
        except (psutil.TimeoutExpired, OSError):
            pass
    for target in [*process.children(recursive=True), process]:
        try:
            target.kill()
        except psutil.NoSuchProcess:
            pass
    print(f"killed {name}")


def up(overrides: dict[str, str] | None = None) -> None:
    config = settings(overrides)
    for service in ORDER:
        for index in range(replicas(config, service)):
            start(service, index, overrides)


def down() -> None:
    for name in sorted(load_state(), key=lambda n: ORDER.index(n.rsplit("-", 1)[0]), reverse=True):
        service, index = name.rsplit("-", 1)
        stop(service, int(index))


def status() -> None:
    for name, pid in sorted(load_state().items()):
        print(f"{name:16} pid={pid} {'running' if alive(pid) else 'DEAD'}")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args == ["up"]:
        up()
    elif args == ["down"]:
        down()
    elif args == ["status"]:
        status()
    elif len(args) == 3 and args[0] in ("start", "stop", "kill") and args[1] in ORDER:
        if args[0] == "start":
            start(args[1], int(args[2]))
        else:
            stop(args[1], int(args[2]), crash=args[0] == "kill")
    else:
        raise SystemExit(__doc__)


