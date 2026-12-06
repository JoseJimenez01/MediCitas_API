"""Generadores de lotes crudos sintéticos para pruebas OLAP.

Son puros (pyarrow + json), sin Spark, para poder reutilizarlos en distintas
imágenes de test.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMAS = {
    "clinicas": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("nombre", pa.string()),
            pa.field("identificador", pa.string()),
            pa.field("zona_horaria", pa.string()),
        ]
    ),
    "profesionales": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_profesional", pa.int32()),
            pa.field("nombre_profesional", pa.string()),
            pa.field("id_especialidad", pa.int32()),
            pa.field("especialidad", pa.string()),
            pa.field("activo", pa.bool_()),
            pa.field("actualizado_en_utc", pa.timestamp("us", tz="UTC")),
        ]
    ),
    "servicios": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_servicio", pa.int32()),
            pa.field("id_especialidad", pa.int32()),
            pa.field("especialidad", pa.string()),
            pa.field("nombre", pa.string()),
            pa.field("duracion_min", pa.int32()),
        ]
    ),
    "citas": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_cita", pa.int32()),
            pa.field("id_cita_origen", pa.int32()),
            pa.field("id_profesional", pa.int32()),
            pa.field("id_servicio", pa.int32()),
            pa.field("creada_utc", pa.timestamp("us", tz="UTC")),
            pa.field("hora_inicio_utc", pa.timestamp("us", tz="UTC")),
            pa.field("hora_fin_utc", pa.timestamp("us", tz="UTC")),
            pa.field("estado", pa.string()),
            pa.field("motivo_cancelada", pa.string()),
            pa.field("version", pa.int32()),
            pa.field("actualizada_en_utc", pa.timestamp("us", tz="UTC")),
            pa.field("cambio_seq", pa.int64()),
        ]
    ),
}

ZONA = "America/Costa_Rica"


def ts(day: int, hour: int = 0, minute: int = 0, month: int = 1) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=timezone.utc)


def cita(
    id_cita: int,
    *,
    cambio_seq: int,
    version: int = 1,
    estado: str = "reservada",
    dia: int = 5,
    mes: int = 1,
    inicio_hour: int = 10,
    fin_hour: int = 10,
    fin_minute: int = 30,
    id_profesional: int = 1,
    id_cita_origen: int | None = None,
    creada_utc: datetime | None = None,
    actualizada_en_utc: datetime | None = None,
) -> dict[str, Any]:
    return {
        "id_clinica": 1,
        "id_cita": id_cita,
        "id_cita_origen": id_cita_origen,
        "id_profesional": id_profesional,
        "id_servicio": 1,
        "creada_utc": creada_utc or ts(1, month=mes),
        "hora_inicio_utc": ts(dia, inicio_hour, month=mes),
        "hora_fin_utc": ts(dia, fin_hour, fin_minute, month=mes),
        "estado": estado,
        "motivo_cancelada": None,
        "version": version,
        "actualizada_en_utc": actualizada_en_utc or ts(dia, 1, month=mes),
        "cambio_seq": cambio_seq,
    }


def dimension_rows(zona: str = ZONA) -> dict[str, list[dict[str, Any]]]:
    return {
        "clinicas": [
            {"id_clinica": 1, "nombre": "Central", "identificador": "CEN-1", "zona_horaria": zona}
        ],
        "profesionales": [
            {
                "id_clinica": 1,
                "id_profesional": 1,
                "nombre_profesional": "Dra. Uno",
                "id_especialidad": 1,
                "especialidad": "General",
                "activo": True,
                "actualizado_en_utc": ts(1),
            }
        ],
        "servicios": [
            {
                "id_clinica": 1,
                "id_servicio": 1,
                "id_especialidad": 1,
                "especialidad": "General",
                "nombre": "Consulta",
                "duracion_min": 30,
            }
        ],
    }


def write_batch(
    base: Path,
    batch_id: str,
    citas: list[dict[str, Any]],
    *,
    mode: str = "incremental",
    lower: int,
    upper: int,
    total: int,
    zona: str = ZONA,
    profesionales: list[dict[str, Any]] | None = None,
) -> tuple[Path, dict[str, Any], str]:
    directory = base / "raw" / batch_id
    directory.mkdir(parents=True, exist_ok=True)
    rows = dimension_rows(zona)
    if profesionales is not None:
        rows["profesionales"] = profesionales
    rows["citas"] = citas

    files: dict[str, Any] = {}
    schemas: dict[str, Any] = {}
    for entity, schema in SCHEMAS.items():
        table = pa.Table.from_pylist(rows[entity], schema=schema)
        path = directory / f"{entity}.parquet"
        pq.write_table(table, path)
        files[entity] = {
            "filename": path.name,
            "rows": table.num_rows,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        schemas[entity] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema
        ]

    manifest = {
        "batch_id": batch_id,
        "mode": mode,
        "status": "COMPLETE",
        "schema_version": "1.0.0",
        "window": {
            "from_cambio_seq": lower,
            "to_cambio_seq": upper,
            "cutoff_ts_utc": datetime(2026, 1, 5, tzinfo=timezone.utc).isoformat(),
        },
        "total_citas_in_oltp_at_cutoff": total,
        "row_counts": {entity: len(values) for entity, values in rows.items()},
        "files": files,
        "schemas": schemas,
    }
    manifest_path = directory / "_MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return directory, manifest, hashlib.sha256(manifest_path.read_bytes()).hexdigest()


def write_state(
    base: Path,
    extraction_seq: int,
    *,
    applied: list[str] | None = None,
    pending: list[str] | None = None,
    last_applied_cambio_seq: int = 0,
) -> Path:
    state = {
        "schema_version": "1.0.0",
        "extraction": {
            "last_cambio_seq": extraction_seq,
            "last_actualizada_en_utc": None,
            "last_batch_id": None,
            "initial_cutoff_seq": None if last_applied_cambio_seq == 0 else last_applied_cambio_seq,
            "initial_cutoff_ts_utc": None,
            "updated_at_utc": None,
        },
        "warehouse": {
            "last_applied_batch_id": applied[-1] if applied else None,
            "last_applied_cambio_seq": last_applied_cambio_seq,
            "last_applied_cutoff_ts_utc": None,
            "applied_batches": applied or [],
            "pending_batches": pending or [],
            "manifest_sha256_by_batch": {},
            "updated_at_utc": None,
        },
    }
    path = base / "state" / "watermarks.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state), encoding="utf-8")
    return path
