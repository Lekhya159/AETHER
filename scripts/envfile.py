"""Loads .env (KEY=VALUE lines) without extra dependencies."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load() -> dict[str, str]:
    """Return .env values merged with the process environment, which wins."""
    values: dict[str, str] = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return {**values, **os.environ}
