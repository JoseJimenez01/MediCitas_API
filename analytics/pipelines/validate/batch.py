"""Validación pura del manifiesto de un lote crudo (sin Spark, sin Parquet).

Estas comprobaciones son compartidas por el CLI de publicación y por el DAG.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Any

from config import SCHEMA_VERSION, require
from load.publication import read_json

BATCH_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")
FILES = ("citas", "clinicas", "profesionales", "servicios")
MANIFEST = "_MANIFEST.json"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_manifest(raw: Path, batch_id: str) -> tuple[Path, dict[str, Any], str]:
    """Verifica identidad, estado, esquema y ventana; devuelve el hash del manifiesto."""
    directory = raw / batch_id
    path = directory / MANIFEST
    require(
        BATCH_ID.fullmatch(batch_id) and path.is_file(),
        f"No hay manifiesto para {batch_id}",
    )
    manifest = read_json(path)
    require(
        manifest.get("status") == "COMPLETE" and manifest.get("batch_id") == batch_id,
        f"El lote {batch_id} no está completo o su identidad es inconsistente",
    )
    require(
        manifest.get("schema_version") == SCHEMA_VERSION,
        f"Versión de lote no admitida en {batch_id}",
    )
    mode = manifest.get("mode")
    window = manifest["window"]
    lower, upper = window["from_cambio_seq"], window["to_cambio_seq"]
    require(
        mode in ("initial", "incremental") and 0 <= lower <= upper,
        f"Modo o ventana inválidos para {batch_id}",
    )
    require(
        mode != "initial" or lower == 0,
        "El histórico requiere un límite inferior igual a cero",
    )
    return directory, manifest, sha256(path)
