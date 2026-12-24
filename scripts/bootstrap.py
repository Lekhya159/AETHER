"""One-time setup:  python scripts/bootstrap.py

Creates .env with random secrets, a virtualenv with dependencies, and the databases.
"""

import os
import secrets
import subprocess
import sys
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PYTHON = ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def main() -> None:
    if sys.version_info < (3, 11):
        raise SystemExit("Python 3.11 or newer is required")
    env = ROOT / ".env"
    if not env.exists():
        text = (ROOT / ".env.example").read_text(encoding="utf-8")
        for name in ("writer", "reader", "admin", "internal", "pgwriter", "pgreader"):
            text = text.replace(f"change-me-{name}", secrets.token_hex(24))
        env.write_text(text, encoding="utf-8")
        raise SystemExit("Created .env. Put your postgres password in POSTGRES_ADMIN_DSN, then run this again.")
    if not PYTHON.exists():
        venv.create(ROOT / ".venv", with_pip=True)
    subprocess.run([PYTHON, "-m", "pip", "install", "-r", ROOT / "requirements.txt"], check=True)
    subprocess.run([PYTHON, ROOT / "scripts" / "setup_db.py"], check=True)
    print(f"Setup complete. Start the platform with:\n  {PYTHON.relative_to(ROOT)} scripts/stack.py up")


if __name__ == "__main__":
    main()
