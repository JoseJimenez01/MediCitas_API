"""Fase LOAD: publicación atómica en el catálogo y recuperación.

La generación de Parquet vive en ``transform.generation``; este módulo solo
cambia las ubicaciones de las tablas, valida los conteos finales y registra el
lote aplicado. Re-exporta ``prepare`` y ``stage_incremental`` por compatibilidad.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession

from config import DB, SQL_DIR, require
from extract.state import mark_batch_applied
from transform.generation import prepare, stage_incremental, sync_snapshot
from validate.batch import load_manifest
from validate.window import classify_batch, journal_info

from .publication import lock, read_json, sync_dir, write_json

__all__ = ["finish", "prepare", "publish", "stage_incremental"]

TABLES = (
    "dim_clinica",
    "dim_profesional",
    "dim_servicio",
    "dim_fecha",
    "fact_cita",
    "ultima_carga",
)


def register(spark: SparkSession, root: Path, snapshot: Path, expected: int) -> None:
    for table in TABLES:
        name = f"{DB}.{table}"
        if spark.catalog.tableExists(name):
            describe = spark.sql(f"DESCRIBE TABLE EXTENDED {name}")
            location = (
                describe.where("col_name = 'Location'").select("data_type").first()
            )
            path = (snapshot / table).as_uri().removeprefix("file:").lstrip("/")
            require(
                location
                and location.data_type.startswith("file:")
                and location.data_type.removeprefix("file:").lstrip("/").rstrip("/")
                == path,
                f"{name} ya apunta a otro warehouse. Usa el catálogo correspondiente a esta entrega.",
            )
    sql = (SQL_DIR / "catalogo.sql").read_text(encoding="utf-8")
    sql = sql.replace("__CATALOG_ROOT__", (root / "medicitas_olap.db").as_uri())
    sql = sql.replace("__SNAPSHOT_ROOT__", snapshot.as_uri())
    for statement in sql.split(";"):
        if statement.strip():
            spark.sql(statement)
    require(
        spark.table(f"{DB}.v_citas").count() == expected,
        "La vista no conserva el grano de una cita",
    )


def refresh_indicator_views(spark: SparkSession) -> None:
    for statement in (SQL_DIR / "catalogo.sql").read_text(encoding="utf-8").split(";"):
        if statement.lstrip().startswith("CREATE OR REPLACE VIEW "):
            spark.sql(statement)


def document_batch(
    state_path: Path, info: dict[str, Any], confirmed_at: datetime | None = None
) -> None:
    """Compatibilidad: delega en el escritor único de `extract.state`."""
    mark_batch_applied(
        state_path.parent.parent,
        info["batch_id"],
        sha256=info["sha256"],
        cutoff=info["cutoff"],
        cutoff_time=info["cutoff_time"],
        obsolete=bool(info.get("obsolete")),
        validate=False,
        confirmed_at=confirmed_at.isoformat() if confirmed_at is not None else None,
    )


def finish(
    spark: SparkSession,
    root: Path,
    control: Path,
    state_path: Path,
    journal: dict[str, Any],
    fail_after: int,
) -> None:
    marker = control / "publishing.json"
    with lock(control / "queries.lock"):
        if journal["mode"] == "initial":
            register(spark, root, root / "medicitas_e2_initial", journal["expected"])
        for index, entry in enumerate(journal["entries"]):
            if index in journal["completed"]:
                continue
            name = f"{DB}.{entry['table']}"
            location = entry["location"]
            month = entry["month"]
            if month is None:
                spark.sql(f"ALTER TABLE {name} SET LOCATION '{location}'")
            else:
                partition = f"PARTITION (mes_atencion = '{month}')"
                spark.sql(
                    f"ALTER TABLE {name} ADD IF NOT EXISTS {partition} LOCATION '{location}'"
                )
                spark.sql(f"ALTER TABLE {name} {partition} SET LOCATION '{location}'")
            journal["completed"].append(index)
            write_json(marker, journal)
            if month is not None and fail_after:
                fail_after -= 1
                if not fail_after:
                    raise RuntimeError(
                        "Falla de prueba tras publicar una partición. Ejecuta --recover."
                    )

        refresh_indicator_views(spark)
        expected = journal["expected"]
        require(
            spark.table(f"{DB}.fact_cita").count() == expected,
            "El total de hechos publicados no concilia",
        )
        require(
            spark.table(f"{DB}.v_citas").count() == expected,
            "La vista no conserva el grano de los hechos",
        )
        table = f"{DB}.ultima_carga"
        location = (
            spark.sql(f"DESCRIBE TABLE EXTENDED {table}")
            .where("col_name = 'Location'")
            .first()
            .data_type
        )
        confirmed_at = datetime.now(timezone.utc)
        spark.createDataFrame(
            [(journal["batch_id"], confirmed_at)], "lote string, actualizado_utc timestamp"
        ).write.mode("overwrite").insertInto(table)
        sync_snapshot(Path(unquote(urlsplit(location).path)))
        document_batch(state_path, journal, confirmed_at)
        marker.unlink()
        sync_dir(control)
    print(
        json.dumps(
            {
                "lote": journal["batch_id"],
                "citas": expected,
                "citas_aplicadas": journal["applied_rows"],
                "estado": "aplicado",
            }
        )
    )


def publish(
    spark: SparkSession,
    root: Path,
    raw: Path,
    control: Path,
    batch: str | None,
    fail_after: int,
) -> None:
    state_path = raw.parent / "state" / "watermarks.json"
    marker = control / "publishing.json"
    if marker.exists():
        journal = read_json(marker)
        require(
            batch is None or batch == journal["batch_id"],
            f"Publicación pendiente de {journal['batch_id']}. Ejecuta --recover primero.",
        )
        finish(spark, root, control, state_path, journal, 0)
        return
    require(batch is not None, "No hay publicación por recuperar")
    directory, manifest, checksum = load_manifest(raw, batch)
    require(
        state_path.is_file(), "Genera primero el lote con el extractor del proyecto"
    )
    state = read_json(state_path)
    decision = classify_batch(state, manifest, batch, checksum)

    if decision["accion"] == "ya_aplicado":
        require(
            spark.catalog.tableExists(f"{DB}.v_citas"),
            "Falta el catálogo asociado al estado del warehouse",
        )
        if "profesional_etiqueta" not in spark.table(f"{DB}.v_citas").columns:
            with lock(control / "queries.lock"):
                refresh_indicator_views(spark)
        print(
            json.dumps({"lote": batch, "citas_aplicadas": 0, "estado": "ya_aplicado"})
        )
        return

    info = journal_info(batch, manifest, checksum)
    if decision["accion"] == "inicial":
        snapshot = prepare(
            spark, root / "medicitas_e2_initial", directory, manifest, checksum
        )
        info.update(
            entries=[], expected=snapshot["citas"], applied_rows=snapshot["citas"]
        )
    elif decision["accion"] == "obsoleto":
        document_batch(state_path, dict(info, obsolete=True))
        print(
            json.dumps(
                {"lote": batch, "citas_aplicadas": 0, "estado": "corte_obsoleto"}
            )
        )
        return
    else:
        info.update(stage_incremental(spark, root, directory, manifest))

    write_json(marker, info)
    finish(spark, root, control, state_path, info, fail_after)
