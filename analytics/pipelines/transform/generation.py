"""Fase TRANSFORM: lectura del lote y generación de Parquet para publicar.

Antes vivía en ``load.publish``. Genera el histórico (``prepare``) o las
generaciones incrementales (``stage_incremental``), guarda la cuarentena de
rechazos y devuelve las métricas de la ejecución. La carga (cambio de
ubicaciones en el catálogo) permanece en ``load.publish``.
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DB, REJECTS_DIR, SNAPSHOT_MARKER, require
from load.publication import read_json, sync_dir, write_json
from validate.batch import FILES, sha256

from .model import KEY, check_rows, create_model, retain_dimension
from .rejects import RejectCollector, build_metrics

MONTH = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])")


def read_batch(
    spark: SparkSession, directory: Path, manifest: dict[str, Any]
) -> tuple[dict[str, DataFrame], int]:
    """Lee los cuatro Parquet y verifica hash, columnas y conteos del manifiesto."""
    frames = {}
    for entity in FILES:
        name = f"{entity}.parquet"
        meta = manifest.get("files", {}).get(entity, {})
        path = directory / name
        require(
            meta.get("filename") == name and path.is_file(),
            f"Falta {name} o la ruta no coincide",
        )
        require(sha256(path) == meta.get("sha256"), f"SHA-256 incorrecto para {name}")
        frame = spark.read.parquet(str(path))
        fields = [
            field["name"] for field in manifest.get("schemas", {}).get(entity, [])
        ]
        require(frame.columns == fields, f"Columnas distintas del manifiesto en {name}")
        require(
            frame.count() == meta.get("rows"),
            f"Recuento distinto del manifiesto en {name}",
        )
        frames[entity] = frame
    count = manifest["files"]["citas"]["rows"]
    require(
        manifest["mode"] != "initial"
        or count == manifest.get("total_citas_in_oltp_at_cutoff"),
        "La carga inicial no concilia con el total de citas en el corte",
    )
    return frames, count


def _leidos(manifest: dict[str, Any]) -> dict[str, int]:
    """Filas leídas del lote según el manifiesto."""
    files = manifest.get("files", {})
    return {
        entity: int(files[entity]["rows"])
        for entity in FILES
        if entity in files and "rows" in files[entity]
    }


def sync_snapshot(root: Path) -> None:
    for current, _, files in os.walk(root, topdown=False):
        directory = Path(current)
        for name in files:
            with (directory / name).open("rb") as stream:
                os.fsync(stream.fileno())
        sync_dir(directory)


def prepare(
    spark: SparkSession,
    target: Path,
    directory: Path,
    manifest: dict[str, Any],
    checksum: str,
    rejects_dir: Path | None = None,
) -> dict[str, Any]:
    """Genera el snapshot inicial y sus métricas."""
    marker = target / SNAPSHOT_MARKER
    if target.exists():
        info = read_json(marker)
        require(
            info["batch_id"] == manifest["batch_id"]
            and info["manifest_sha256"] == checksum,
            "Ya existe otro snapshot inicial. La sustitución e ingesta incremental corresponden a E2-08.",
        )
        return info
    collector = RejectCollector(spark, manifest["batch_id"], rejects_dir or REJECTS_DIR)
    frames, count = read_batch(spark, directory, manifest)
    model = create_model(frames, manifest["window"], spark, rejects=collector)
    summary = collector.summary()
    collector.write()
    rejected_citas = summary["por_entidad"].get("citas", 0)
    expected = count - rejected_citas
    metrics = build_metrics(_leidos(manifest), summary, expected)
    require(
        model["fact_cita"].count() == expected,
        "El número de hechos no coincide con el histórico válido",
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".preparacion-", dir=target.parent) as temporary:
        staging = Path(temporary)
        for name, frame in model.items():
            writer = frame.write
            if name == "fact_cita":
                writer = writer.partitionBy("mes_atencion")
            writer.parquet(str(staging / name))
        written = (
            spark.read.schema(model["fact_cita"].schema)
            .parquet(str(staging / "fact_cita"))
            .count()
        )
        require(
            written == expected, "El Parquet de hechos no concilia con el lote inicial"
        )
        stamp = datetime.now(timezone.utc)
        latest = spark.createDataFrame(
            [(manifest["batch_id"], stamp)], "lote string, actualizado_utc timestamp"
        )
        latest.write.parquet(str(staging / "ultima_carga"))
        info = {
            "batch_id": manifest["batch_id"],
            "manifest_sha256": checksum,
            "citas": expected,
            "metrics": metrics,
        }
        write_json(staging / SNAPSHOT_MARKER, info)
        sync_snapshot(staging)
        staging.chmod(0o755)
        staging.rename(target)
        sync_dir(target.parent)
    return info


def stage_incremental(
    spark: SparkSession,
    root: Path,
    directory: Path,
    manifest: dict[str, Any],
    rejects_dir: Path | None = None,
) -> dict[str, Any]:
    """Genera una nueva generación Parquet con solo las particiones afectadas."""
    current = spark.table(f"{DB}.fact_cita")
    current_prof = spark.table(f"{DB}.dim_profesional")
    collector = RejectCollector(spark, manifest["batch_id"], rejects_dir or REJECTS_DIR)
    frames, _ = read_batch(spark, directory, manifest)
    model = create_model(
        frames,
        manifest["window"],
        spark,
        previous=current,
        rejects=collector,
        previous_dim_profesional=current_prof,
    )
    summary = collector.summary()
    collector.write()
    rejected_citas = summary["por_entidad"].get("citas", 0)
    old_positions = current.select(
        *KEY,
        F.col("version").alias("version_previa"),
        F.col("mes_atencion").alias("mes_previo"),
    )
    changes = (
        model["fact_cita"]
        .join(old_positions, KEY, "left")
        .where("version_previa IS NULL OR version > version_previa")
        .cache()
    )
    applied = changes.count()
    added = changes.where("version_previa IS NULL").count()
    expected = current.count() + added
    total = int(manifest["total_citas_in_oltp_at_cutoff"])
    if rejected_citas == 0:
        require(
            expected == total,
            "El total esperado no concilia con el OLTP. Verifica el orden y la continuidad de los lotes crudos.",
        )
    else:
        require(
            expected <= total,
            "El total de hechos válidos supera el OLTP; revisa la cuarentena de rechazos.",
        )
    metrics = build_metrics(_leidos(manifest), summary, applied)
    metrics["diferencia_oltp"] = total - expected

    generation = (
        root / "medicitas_e2_generations" / f"{manifest['batch_id']}-{uuid4().hex}"
    )
    generation.mkdir(parents=True)
    entries: list[dict[str, str | None]] = []

    def write_table(name: str, frame: DataFrame, month: str | None = None) -> None:
        path = generation / name
        if month is not None:
            path /= month
        frame.write.parquet(str(path))
        entries.append({"table": name, "month": month, "location": path.as_uri()})

    dimensions = (
        ("dim_clinica", "clinica_sk"),
        ("dim_servicio", "servicio_sk"),
        ("dim_fecha", "fecha_sk"),
    )
    for name, key in dimensions:
        dimension = retain_dimension(spark.table(f"{DB}.{name}"), model[name], key)
        write_table(name, dimension)
    # dim_profesional ya contiene el historial completo SCD tipo 2 validado.
    write_table("dim_profesional", model["dim_profesional"])

    months = (
        changes.select("mes_atencion")
        .union(changes.select("mes_previo"))
        .where("mes_atencion IS NOT NULL")
        .distinct()
    )
    kept = changes.drop("version_previa", "mes_previo")
    for row in months.orderBy("mes_atencion").collect():
        month = row.mes_atencion
        require(MONTH.fullmatch(month), f"Mes de partición inválido: {month}")
        untouched = current.where(F.col("mes_atencion") == month).join(
            changes.select(*KEY), KEY, "left_anti"
        )
        replacement = untouched.unionByName(kept.where(F.col("mes_atencion") == month))
        check_rows(
            replacement,
            KEY,
            [col for col in current.columns if col != "id_cita_origen"],
            f"partición {month}",
        )
        write_table("fact_cita", replacement.drop("mes_atencion"), month)

    timestamp = datetime.now(timezone.utc)
    latest = spark.createDataFrame(
        [(manifest["batch_id"], timestamp)], "lote string, actualizado_utc timestamp"
    )
    write_table("ultima_carga", latest)
    sync_snapshot(generation)
    sync_dir(generation.parent)
    sync_dir(root)
    changes.unpersist()
    return {
        "entries": entries,
        "expected": expected,
        "applied_rows": applied,
        "rechazados": rejected_citas,
        "metrics": metrics,
    }
