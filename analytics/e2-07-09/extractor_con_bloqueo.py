import os
import subprocess
import sys
from pathlib import Path

from publication import initialize_locks, lock


def main() -> int:
    control = Path(os.environ.get("MEDICITAS_CONTROL", "/opt/medicitas/control"))
    initialize_locks(control)
    with lock(control / "pipeline.lock") as guard:
        command = [sys.executable, "-m", "olap.extract", *sys.argv[1:]]
        return subprocess.call(command, pass_fds=(guard.fileno(),))


if __name__ == "__main__":
    sys.exit(main())
