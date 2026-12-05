"""Extractor por lotes OLTP PostgreSQL -> Zona Cruda Parquet (E2-1, E2-2, E2-3).

Caracteristicas clave:
- Conecta con cuenta de permisos minimos (app_olap_extractor) que solo lee vistas sin PII.
- Usa corte consistente via fn_olap_corte_citas() (LOCK TABLE cita IN SHARE MODE) dentro
  de la transaccion de extraccion para eliminar huecos por commits tardios o empates.
- Persiste en directorio temporal .tmp_<batch_id>/, valida esquema/conteos/checksums y
  promueve atomicamente a raw/<batch_id>/ con _MANIFEST.json en status COMPLETE.
- Solo avanza extraction.last_cambio_seq despues de validar el lote persistido.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from .schemas import ENTITY_SPECS, EntityExtractionSpec, SCHEMA_VERSION
from .state import (
    EXTRACTION_LOG_FILENAME,
    MANIFEST_FILENAME,
    append_jsonl,
    atomic_write_json,
    list_pending_warehouse_batches,
    list_ready_batches,
    load_state,
    raw_dir,
    save_state,
    sha256_file,
    utc_now_iso,
    validate_batch_directory,
)


class ExtractionFaultError(RuntimeError):
    """Falla controlada (o simulada para CA4) durante una fase de extraccion."""


@dataclass(frozen=True)
class ExtractionResult:
    batch_id: str
    mode: str
    batch_dir: Path
    from_cambio_seq: int
    to_cambio_seq: int
    cutoff_ts_utc: str
    extracted_citas: int
    total_citas_at_cutoff: int
    row_counts: dict[str, int]
    manifest: dict[str, Any]


def _default_base_dir() -> Path:
    return Path(os.environ.get("OLAP_DATA_DIR", "/opt/medicitas/olap"))


def _build_pg_dsn() -> str:
    dsn = os.environ.get("OLAP_DB_DSN")
    if dsn:
        return dsn
    host = os.environ.get("POSTGRES_HOST", "bd")
    port = os.environ.get("POSTGRES_PORT", "5432")
    dbname = os.environ.get("POSTGRES_DB", "medicitasdb")
    user = os.environ.get("OLAP_DB_USER", "medicitas_olap")
    password = os.environ.get("OLAP_DB_PASSWORD", "")
    if not password:
        raise RuntimeError("OLAP_DB_PASSWORD es obligatorio para ejecutar la extraccion.")
    return f"host={host} port={port} dbname={dbname} user={user} password={password}"


def _generate_batch_id(mode: str) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    short = uuid.uuid4().hex[:8]
    return f"batch_{ts}_{mode}_{short}"


def _rows_to_table(spec: EntityExtractionSpec, rows: list[tuple[Any, ...]]) -> pa.Table:
    columns_data: dict[str, list[Any]] = {name: [] for name in spec.columns()}
    col_names = spec.columns()
    for row in rows:
        for idx, col_name in enumerate(col_names):
            val = row[idx]
            if isinstance(val, datetime) and val.tzinfo is None:
                val = val.replace(tzinfo=timezone.utc)
            columns_data[col_name].append(val)

    arrays = [
        pa.array(columns_data[field.name], type=field.type)
        for field in spec.arrow_schema
    ]
    return pa.Table.from_arrays(arrays, schema=spec.arrow_schema)


def _validate_citas_window(
    table: pa.Table, from_seq: int, to_seq: int
) -> tuple[str | None, str | None]:
    if table.num_rows == 0:
        return None, None
    seqs = table.column("cambio_seq").to_pylist()
    versions = table.column("version").to_pylist()
    actualizadas = table.column("actualizada_en_utc").to_pylist()

    if min(seqs) <= from_seq:
        raise RuntimeError(
            f"Violacion de ventana inferior: min(cambio_seq)={min(seqs)} <= from_seq={from_seq}"
        )
    if max(seqs) > to_seq:
        raise RuntimeError(
            f"Violacion de ventana superior: max(cambio_seq)={max(seqs)} > to_seq={to_seq}"
        )
    if len(set(seqs)) != len(seqs):
        raise RuntimeError("Se detectaron cambio_seq duplicados dentro del mismo lote.")
    if min(versions) < 1:
        raise RuntimeError(f"Version de cita invalida detectada: {min(versions)}")

    min_ts = min(actualizadas).astimezone(timezone.utc).isoformat()
    max_ts = max(actualizadas).astimezone(timezone.utc).isoformat()
    return min_ts, max_ts


def run_extraction(
    mode: str = "incremental",
    base_dir: Path | None = None,
    dsn: str | None = None,
    batch_id: str | None = None,
    fail_at: str | None = None,
) -> ExtractionResult:
    """Ejecuta una extraccion de corte consistente desde OLTP hacia raw/<batch_id>/."""
    if mode not in ("initial", "incremental"):
        raise ValueError(f"Modo invalido: {mode!r}. Use 'initial' o 'incremental'.")

    root_dir = base_dir or _default_base_dir()
    conn_dsn = dsn or _build_pg_dsn()
    state = load_state(root_dir)

    if mode == "initial":
        from_seq = 0
    else:
        from_seq = int(state["extraction"].get("last_cambio_seq", 0))

    resolved_batch_id = batch_id or _generate_batch_id(mode)
    raw_root = raw_dir(root_dir)
    raw_root.mkdir(parents=True, exist_ok=True)
    tmp_dir = raw_root / f".tmp_{resolved_batch_id}"
    final_dir = raw_root / resolved_batch_id

    if final_dir.exists():
        raise FileExistsError(f"El directorio de lote ya existe: {final_dir}")
    if tmp_dir.exists():
        raise FileExistsError(f"El directorio temporal ya existe: {tmp_dir}")

    started_at_utc = utc_now_iso()
    extracted_rows: dict[str, list[tuple[Any, ...]]] = {}

    # 1. Lectura transaccional con corte consistente (SHARE lock breve sobre cita)
    with psycopg.connect(conn_dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT cutoff_seq, cutoff_ts, total_citas FROM fn_olap_corte_citas()")
            cutoff_row = cur.fetchone()
            if cutoff_row is None:
                raise RuntimeError("fn_olap_corte_citas() no devolvio resultado.")
            cutoff_seq = int(cutoff_row[0])
            cutoff_ts: datetime = cutoff_row[1]
            total_citas = int(cutoff_row[2])

            for spec in ENTITY_SPECS:
                cols_sql = ", ".join(spec.columns())
                if spec.incremental:
                    cur.execute(
                        f"SELECT {cols_sql} FROM {spec.view_name} "
                        f"WHERE cambio_seq > %s AND cambio_seq <= %s "
                        f"ORDER BY {spec.order_by}",
                        (from_seq, cutoff_seq),
                    )
                else:
                    cur.execute(
                        f"SELECT {cols_sql} FROM {spec.view_name} ORDER BY {spec.order_by}"
                    )
                extracted_rows[spec.name] = cur.fetchall()
        conn.commit()

    cutoff_ts_utc = cutoff_ts.astimezone(timezone.utc).isoformat()

    # 2. Persistencia en zona temporal (.tmp_<batch_id>/) con esquema explicito
    tmp_dir.mkdir(parents=True, exist_ok=False)
    files_meta: dict[str, dict[str, Any]] = {}
    row_counts: dict[str, int] = {}
    min_act_utc: str | None = None
    max_act_utc: str | None = None

    # Manifiesto preliminar en estado IN_PROGRESS para trazabilidad si ocurre falla
    atomic_write_json(
        tmp_dir / MANIFEST_FILENAME,
        {
            "batch_id": resolved_batch_id,
            "mode": mode,
            "status": "IN_PROGRESS",
            "schema_version": SCHEMA_VERSION,
            "started_at_utc": started_at_utc,
        },
    )

    for idx, spec in enumerate(ENTITY_SPECS):
        table = _rows_to_table(spec, extracted_rows[spec.name])
        if spec.name == "citas":
            min_act_utc, max_act_utc = _validate_citas_window(table, from_seq, cutoff_seq)

        target_file = tmp_dir / spec.filename
        pq.write_table(table, target_file, compression="snappy")

        # Falla inyectada durante escritura para probar CA4 / recuperacion
        if fail_at == "mid_write" and idx == 0:
            raise ExtractionFaultError("Falla simulada durante escritura de archivos crudos (mid_write).")

        # Validacion inmediata tras escribir: relectura de esquema y conteo
        reloaded = pq.read_table(target_file)
        if reloaded.num_rows != table.num_rows:
            raise RuntimeError(f"Error de verificacion al releer {target_file.name}")

        files_meta[spec.name] = {
            "filename": spec.filename,
            "rows": reloaded.num_rows,
            "bytes": target_file.stat().st_size,
            "sha256": sha256_file(target_file),
        }
        row_counts[spec.name] = reloaded.num_rows

    if fail_at == "before_commit_dir":
        raise ExtractionFaultError(
            "Falla simulada antes de finalizar el manifiesto y promover el lote (before_commit_dir)."
        )

    validated_at_utc = utc_now_iso()
    manifest: dict[str, Any] = {
        "batch_id": resolved_batch_id,
        "mode": mode,
        "status": "COMPLETE",
        "schema_version": SCHEMA_VERSION,
        "source": {
            "engine": "postgresql",
            "isolation_strategy": "LOCK TABLE cita IN SHARE MODE via fn_olap_corte_citas()",
            "no_pii_enforced": True,
        },
        "window": {
            "from_cambio_seq": from_seq,
            "to_cambio_seq": cutoff_seq,
            "cutoff_ts_utc": cutoff_ts_utc,
            "min_actualizada_en_utc": min_act_utc,
            "max_actualizada_en_utc": max_act_utc,
        },
        "total_citas_in_oltp_at_cutoff": total_citas,
        "extracted_citas": row_counts["citas"],
        "row_counts": row_counts,
        "files": files_meta,
        "schemas": {spec.name: spec.to_manifest_schema() for spec in ENTITY_SPECS},
        "started_at_utc": started_at_utc,
        "validated_at_utc": validated_at_utc,
    }

    # 3. Escribir manifiesto final y promover atomicamente .tmp_<batch_id> -> <batch_id>
    atomic_write_json(tmp_dir / MANIFEST_FILENAME, manifest)
    os.replace(tmp_dir, final_dir)

    # Validar el directorio promovido antes de mover el punto de control
    validate_batch_directory(final_dir)

    if fail_at == "after_manifest_before_watermark":
        raise ExtractionFaultError(
            "Falla simulada tras promover lote completo pero antes de avanzar el punto de control."
        )

    # 4. Avanzar punto de control de extraccion (separado del estado de aplicacion al warehouse)
    now_utc = utc_now_iso()
    state["extraction"]["last_cambio_seq"] = max(
        int(state["extraction"].get("last_cambio_seq", 0)),
        cutoff_seq,
    )
    if max_act_utc is not None:
        state["extraction"]["last_actualizada_en_utc"] = max_act_utc
    state["extraction"]["last_batch_id"] = resolved_batch_id
    state["extraction"]["updated_at_utc"] = now_utc
    if mode == "initial" or state["extraction"]["initial_cutoff_seq"] is None:
        state["extraction"]["initial_cutoff_seq"] = cutoff_seq
        state["extraction"]["initial_cutoff_ts_utc"] = cutoff_ts_utc

    pending: list[str] = state["warehouse"]["pending_batches"]
    if resolved_batch_id not in pending and resolved_batch_id not in state["warehouse"]["applied_batches"]:
        pending.append(resolved_batch_id)

    save_state(root_dir, state)

    append_jsonl(
        root_dir / "state" / EXTRACTION_LOG_FILENAME,
        {
            "batch_id": resolved_batch_id,
            "mode": mode,
            "status": "COMPLETE",
            "from_cambio_seq": from_seq,
            "to_cambio_seq": cutoff_seq,
            "cutoff_ts_utc": cutoff_ts_utc,
            "row_counts": row_counts,
            "completed_at_utc": now_utc,
        },
    )

    return ExtractionResult(
        batch_id=resolved_batch_id,
        mode=mode,
        batch_dir=final_dir,
        from_cambio_seq=from_seq,
        to_cambio_seq=cutoff_seq,
        cutoff_ts_utc=cutoff_ts_utc,
        extracted_citas=row_counts["citas"],
        total_citas_at_cutoff=total_citas,
        row_counts=row_counts,
        manifest=manifest,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="MediCitas OLAP - Extraccion por lotes confiables (E2-1, E2-2, E2-3)"
    )
    parser.add_argument(
        "--mode",
        choices=("initial", "incremental"),
        default="incremental",
        help="Modo de extraccion: initial (desde seq 0) o incremental (desde ultimo watermark).",
    )
    parser.add_argument(
        "--base-dir",
        type=Path,
        default=None,
        help="Directorio base persistente (por defecto OLAP_DATA_DIR o /opt/medicitas/olap).",
    )
    parser.add_argument(
        "--batch-id",
        type=str,
        default=None,
        help="Identificador explicito de lote (opcional).",
    )
    parser.add_argument(
        "--fail-at",
        choices=("mid_write", "before_commit_dir", "after_manifest_before_watermark"),
        default=None,
        help="Inyeccion controlada de falla para pruebas de recuperacion (CA4).",
    )
    parser.add_argument(
        "--list-batches",
        action="store_true",
        help="Muestra lotes crudos listos, pendientes de warehouse y estado de watermarks.",
    )
    args = parser.parse_args(argv)

    base = args.base_dir or _default_base_dir()
    if args.list_batches:
        summary = {
            "state": load_state(base),
            "ready_batches": [
                {
                    "batch_id": b["batch_id"],
                    "mode": b["mode"],
                    "window": b["window"],
                    "row_counts": b["row_counts"],
                    "status": b["status"],
                }
                for b in list_ready_batches(base)
            ],
            "pending_warehouse_batch_ids": [
                b["batch_id"] for b in list_pending_warehouse_batches(base)
            ],
        }
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0

    result = run_extraction(
        mode=args.mode,
        base_dir=base,
        batch_id=args.batch_id,
        fail_at=args.fail_at,
    )
    print(
        json.dumps(
            {
                "batch_id": result.batch_id,
                "mode": result.mode,
                "batch_dir": str(result.batch_dir),
                "from_cambio_seq": result.from_cambio_seq,
                "to_cambio_seq": result.to_cambio_seq,
                "cutoff_ts_utc": result.cutoff_ts_utc,
                "extracted_citas": result.extracted_citas,
                "total_citas_at_cutoff": result.total_citas_at_cutoff,
                "row_counts": result.row_counts,
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
