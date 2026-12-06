"""Gestion atomica de puntos de control y validacion de lotes crudos (E2-2, E2-3).

Mantiene explicitamente separados:
- extraction: ultimo corte seguro extraido del OLTP (solo avanza tras persistir y validar el lote).
- warehouse : lotes pendientes y aplicados al almacen dimensional (para reintentos independientes).
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from config import SCHEMA_VERSION

MANIFEST_FILENAME = "_MANIFEST.json"
WATERMARK_FILENAME = "watermarks.json"
EXTRACTION_LOG_FILENAME = "extraction_log.jsonl"

DEFAULT_STATE_TEMPLATE: dict[str, Any] = {
    "schema_version": SCHEMA_VERSION,
    "extraction": {
        "last_cambio_seq": 0,
        "last_actualizada_en_utc": None,
        "last_batch_id": None,
        "initial_cutoff_seq": None,
        "initial_cutoff_ts_utc": None,
        "updated_at_utc": None,
    },
    "warehouse": {
        "last_applied_batch_id": None,
        "last_applied_cambio_seq": 0,
        "last_applied_cutoff_ts_utc": None,
        "applied_batches": [],
        "pending_batches": [],
        "manifest_sha256_by_batch": {},
        "updated_at_utc": None,
    },
}


class BatchManifestError(RuntimeError):
    """Error de integridad o completitud en un lote crudo."""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_json(target: Path, payload: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    data = json.dumps(payload, indent=2, sort_keys=False, ensure_ascii=False) + "\n"
    with tmp_path.open("w", encoding="utf-8") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, target)


def append_jsonl(target: Path, record: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(record, ensure_ascii=False) + "\n"
    with target.open("a", encoding="utf-8") as fh:
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())


def state_path(base_dir: Path) -> Path:
    return base_dir / "state" / WATERMARK_FILENAME


def raw_dir(base_dir: Path) -> Path:
    return base_dir / "raw"


def load_state(base_dir: Path) -> dict[str, Any]:
    path = state_path(base_dir)
    if not path.exists():
        return copy.deepcopy(DEFAULT_STATE_TEMPLATE)
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    merged = copy.deepcopy(DEFAULT_STATE_TEMPLATE)
    merged["schema_version"] = data.get("schema_version", SCHEMA_VERSION)
    merged["extraction"].update(data.get("extraction", {}))
    merged["warehouse"].update(data.get("warehouse", {}))
    return merged


def save_state(base_dir: Path, state: dict[str, Any]) -> None:
    atomic_write_json(state_path(base_dir), state)


def validate_batch_directory(batch_dir: Path) -> dict[str, Any]:
    """Verifica que un directorio de lote este completo, consistente e integro.

    Una carpeta temporal (.tmp_*) o un lote sin _MANIFEST.json en estado COMPLETE
    o con conteo/hash inconsistente se rechaza y nunca se considera listo (E2-3, CA4).
    """
    # Importación diferida: el publicador Spark no necesita pyarrow para leer el
    # manifiesto, solo la validación de lotes crudos lo requiere.
    import pyarrow.parquet as pq

    from .schemas import ENTITY_SCHEMAS

    if not batch_dir.is_dir():
        raise BatchManifestError(f"Ruta de lote inexistente: {batch_dir}")
    if batch_dir.name.startswith("."):
        raise BatchManifestError(f"Directorio temporal/incompleto ignorado: {batch_dir.name}")

    manifest_file = batch_dir / MANIFEST_FILENAME
    if not manifest_file.is_file():
        raise BatchManifestError(f"Falta {MANIFEST_FILENAME} en {batch_dir.name}")

    try:
        with manifest_file.open("r", encoding="utf-8") as fh:
            manifest = json.load(fh)
    except json.JSONDecodeError as exc:
        raise BatchManifestError(f"Manifiesto corrupto en {batch_dir.name}: {exc}") from exc

    if manifest.get("status") != "COMPLETE":
        raise BatchManifestError(
            f"Lote {batch_dir.name} no esta finalizado (status={manifest.get('status')!r})"
        )

    files_meta = manifest.get("files")
    if not isinstance(files_meta, dict):
        raise BatchManifestError(f"Seccion 'files' invalida en manifiesto de {batch_dir.name}")

    for entity_name, spec in ENTITY_SCHEMAS.items():
        if entity_name not in files_meta:
            raise BatchManifestError(f"Falta entidad '{entity_name}' en manifiesto de {batch_dir.name}")
        meta = files_meta[entity_name]
        file_path = batch_dir / meta["filename"]
        if not file_path.is_file():
            raise BatchManifestError(f"Archivo faltante en lote {batch_dir.name}: {meta['filename']}")

        actual_hash = sha256_file(file_path)
        if actual_hash != meta["sha256"]:
            raise BatchManifestError(
                f"Checksum SHA-256 invalido para {file_path.name} en {batch_dir.name}"
            )

        table = pq.read_table(file_path)
        if table.num_rows != meta["rows"]:
            raise BatchManifestError(
                f"Conteo inconsistente en {file_path.name}: esperado {meta['rows']}, leido {table.num_rows}"
            )
        if tuple(table.schema.names) != spec.columns():
            raise BatchManifestError(
                f"Esquema inconsistente en {file_path.name}: {table.schema.names} != {list(spec.columns())}"
            )

    return manifest


def list_ready_batches(base_dir: Path) -> list[dict[str, Any]]:
    """Lista unicamente los lotes crudos completos y validados, en orden cronologico."""
    root = raw_dir(base_dir)
    if not root.exists():
        return []
    ready: list[dict[str, Any]] = []
    for entry in sorted(root.iterdir()):
        if not entry.is_dir() or entry.name.startswith("."):
            continue
        try:
            manifest = validate_batch_directory(entry)
            manifest["_path"] = str(entry)
            ready.append(manifest)
        except BatchManifestError:
            continue
    return ready


def list_pending_warehouse_batches(base_dir: Path) -> list[dict[str, Any]]:
    """Devuelve lotes crudos listos que aun no han sido aplicados al warehouse."""
    state = load_state(base_dir)
    applied = set(state["warehouse"].get("applied_batches", []))
    return [b for b in list_ready_batches(base_dir) if b["batch_id"] not in applied]


def mark_batch_applied(
    base_dir: Path,
    batch_id: str,
    *,
    sha256: str | None = None,
    cutoff: int | None = None,
    cutoff_time: str | None = None,
    obsolete: bool = False,
    validate: bool = True,
    confirmed_at: str | None = None,
) -> dict[str, Any]:
    """Único escritor del estado `warehouse` de un lote aplicado.

    No altera el corte de extracción. Los parámetros opcionales permiten al
    publicador registrar exactamente el manifiesto que aplicó; si se omiten,
    se derivan del propio lote crudo. El publicador Spark pasa
    ``validate=False`` porque ya validó el lote con Spark y no tiene pyarrow.
    """
    batch_path = raw_dir(base_dir) / batch_id
    manifest = validate_batch_directory(batch_path) if validate else None
    state = load_state(base_dir)
    warehouse = state["warehouse"]

    digest = sha256 or sha256_file(batch_path / MANIFEST_FILENAME)
    manifests: dict[str, str] = warehouse.setdefault("manifest_sha256_by_batch", {})
    previous = manifests.get(batch_id)
    if previous is not None and previous != digest:
        raise BatchManifestError(
            f"El lote {batch_id} ya fue aplicado con otro manifiesto"
        )
    manifests[batch_id] = digest

    applied: list[str] = warehouse["applied_batches"]
    if batch_id not in applied:
        applied.append(batch_id)

    pending: list[str] = warehouse["pending_batches"]
    if batch_id in pending:
        pending.remove(batch_id)

    # Un corte obsoleto se documenta para no reintentarlo, pero no rebota el
    # último corte aplicado ni cambia la marca de actualización.
    if not obsolete:
        window = (
            manifest
            or json.loads(
                (batch_path / MANIFEST_FILENAME).read_text(encoding="utf-8")
            )
        )["window"]
        applied_seq = (
            int(cutoff) if cutoff is not None else int(window["to_cambio_seq"])
        )
        warehouse["last_applied_batch_id"] = batch_id
        warehouse["last_applied_cambio_seq"] = applied_seq
        warehouse["last_applied_cutoff_ts_utc"] = (
            cutoff_time or window["cutoff_ts_utc"]
        )
        warehouse["updated_at_utc"] = confirmed_at or utc_now_iso()

    save_state(base_dir, state)
    return state
