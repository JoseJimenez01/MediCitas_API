"""Entrada CLI de la fase EXTRACT: mantiene ``pipeline.lock`` durante la extracción."""

from __future__ import annotations

import subprocess
import sys

from config import CONTROL_DIR
from load.publication import initialize_locks, lock


def main() -> int:
    initialize_locks(CONTROL_DIR)
    with lock(CONTROL_DIR / "pipeline.lock") as guard:
        command = [sys.executable, "-m", "extract", *sys.argv[1:]]
        return subprocess.call(command, pass_fds=(guard.fileno(),))


if __name__ == "__main__":
    sys.exit(main())
