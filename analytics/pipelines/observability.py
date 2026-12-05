"""Registro de ejecuciones del DAG en JSONL.

El archivo vive en ``analytics/metrics`` (montado en ``/opt/medicitas/metrics``)
para que las métricas sobrevivan a ``airflow_home`` y puedan consultarse sin
entrar a la UI de Airflow.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from config import METRICS_FILE


def write_run_metric(record: dict[str, Any], path: Path | None = None) -> Path:
    """Añade una ejecución al JSONL con escritura atómica por línea."""
    target = Path(path or METRICS_FILE)
    target.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False, sort_keys=False) + "\n"
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    with os.fdopen(fd, "a", encoding="utf-8") as stream:
        stream.write(line)
        stream.flush()
        os.fsync(stream.fileno())
    return target


def read_run_metrics(path: Path | None = None) -> list[dict[str, Any]]:
    """Lee todas las ejecuciones registradas, en orden cronológico."""
    target = Path(path or METRICS_FILE)
    if not target.is_file():
        return []
    return [
        json.loads(line)
        for line in target.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
