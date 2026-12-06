from __future__ import annotations

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, BinaryIO


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: dict[str, Any]) -> None:
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
    sync_dir(path.parent)


@contextmanager
def lock(
    path: Path, mode: int = fcntl.LOCK_EX, *, read_only: bool = False
) -> Iterator[BinaryIO]:
    with path.open("rb" if read_only else "a+b") as file:
        fcntl.flock(file, mode)
        yield file


def initialize_locks(control: Path) -> None:
    control.mkdir(parents=True, exist_ok=True)
    for name in ("pipeline.lock", "queries.lock"):
        lock_file = control / name
        lock_file.touch(exist_ok=True)
        try:
            os.chmod(lock_file, 0o644)
        except PermissionError:
            pass
