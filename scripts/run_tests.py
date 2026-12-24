"""Run with the venv Python:  run_tests.py [unit|integration|fault|all]"""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUITES = {"unit": ["tests/unit"], "integration": ["tests/integration", "-rs"],
          "fault": ["tests/fault_injection", "-rs", "-s"]}

choice = sys.argv[1] if len(sys.argv) > 1 else "unit"
if choice != "all" and choice not in SUITES:
    raise SystemExit(__doc__)
failed = 0
for name in SUITES if choice == "all" else [choice]:
    failed |= subprocess.run([sys.executable, "-m", "pytest", *SUITES[name]], cwd=ROOT).returncode != 0
raise SystemExit(failed)
