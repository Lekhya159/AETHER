"""Environment-based settings for the Python services."""

import os


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name) or default
    if value is None:
        raise RuntimeError(f"missing required environment variable {name}")
    return value


def env_int(name: str, default: int) -> int:
    return int(env(name, str(default)))


def env_float(name: str, default: float) -> float:
    return float(env(name, str(default)))


def env_list(name: str) -> list[str]:
    return [item.strip() for item in env(name).split(",") if item.strip()]
