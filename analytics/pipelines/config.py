"""Configuración compartida por las fases extract / transform / load.

Concentra las rutas que antes estaban repetidas en cada script, de modo que el
mismo código funcione en el repositorio y dentro de los contenedores:
- en el repo: ``analytics/sql``;
- en el contenedor (PYTHONPATH=/opt/medicitas/pipelines): ``/opt/medicitas/sql``.
"""

from __future__ import annotations

import os
from pathlib import Path

PIPELINES_DIR = Path(__file__).resolve().parent
ANALYTICS_DIR = PIPELINES_DIR.parent

SQL_DIR = Path(os.environ.get("MEDICITAS_SQL_DIR", ANALYTICS_DIR / "sql"))
OLAP_DATA_DIR = Path(os.environ.get("OLAP_DATA_DIR", "/opt/medicitas/olap"))
OLAP_RAW_DIR = OLAP_DATA_DIR / "raw"
WAREHOUSE_DIR = Path(os.environ.get("MEDICITAS_WAREHOUSE_DIR", "/opt/warehouse"))
REJECTS_DIR = Path(os.environ.get("MEDICITAS_REJECTS_DIR", WAREHOUSE_DIR / "rejects"))
CONTROL_DIR = Path(os.environ.get("MEDICITAS_CONTROL", "/opt/medicitas/control"))
METRICS_DIR = Path(os.environ.get("MEDICITAS_METRICS_DIR", ANALYTICS_DIR / "metrics"))
METRICS_FILE = METRICS_DIR / "dag_runs.jsonl"

SCHEMA_VERSION = "1.0.0"
SNAPSHOT_MARKER = "_SNAPSHOT.json"
DB = "medicitas_olap"


def require(condition: object, message: str) -> None:
    """Validación común a las reglas de transformación y de publicación."""
    if not condition:
        raise ValueError(message)
