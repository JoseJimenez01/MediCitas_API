"""Fase LOAD: validación del lote, generaciones Parquet y publicación atómica.

Funciones trasladadas desde el antiguo ``warehouse.py`` sin cambios de lógica.
El modelo que se publica se construye en ``transform.model``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DB, SQL_DIR, require
from transform.model import KEY, check_rows, create_model, retain_dimension

from .publication import lock, read_json, sync_dir, write_json

BATCH_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")
FILES = ("citas", "clinicas", "profesionales", "servicios")
MONTH = re.compile(r"[0-9]{4}-(0[1-9]|1[0-2])")
MANIFEST = "_MANIFEST.json"
SNAPSHOT_MARKER = "_SNAPSHOT.json"
TABLES = (
    "dim_clinica",
    "dim_profesional",
    "dim_servicio",
    "dim_fecha",
    "fact_cita",
    "ultima_carga",
)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_manifest(raw: Path, batch_id: str) -> tuple[Path, dict[str, Any], str]:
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
        manifest.get("schema_version") == "1.0.0",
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


def read_batch(
    spark: SparkSession, directory: Path, manifest: dict[str, Any]
) -> tuple[dict[str, DataFrame], int]:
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


def prepare(
    spark: SparkSession,
    target: Path,
    directory: Path,
    manifest: dict[str, Any],
    checksum: str,
) -> dict[str, Any]:
    marker = target / SNAPSHOT_MARKER
    if target.exists():
        info = read_json(marker)
        require(
            info["batch_id"] == manifest["batch_id"]
            and info["manifest_sha256"] == checksum,
            "Ya existe otro snapshot inicial. La sustitución e ingesta incremental corresponden a E2-08.",
        )
        return info
    frames, count = read_batch(spark, directory, manifest)
    model = create_model(frames, manifest["window"], spark)
    require(
        model["fact_cita"].count() == count,
        "El número de hechos no coincide con el histórico",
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
            written == count, "El Parquet de hechos no concilia con el lote inicial"
        )
        stamp = datetime.now(timezone.utc)
        latest = spark.createDataFrame(
            [(manifest["batch_id"], stamp)], "lote string, actualizado_utc timestamp"
        )
        latest.write.parquet(str(staging / "ultima_carga"))
        info = {
            "batch_id": manifest["batch_id"],
            "manifest_sha256": checksum,
            "citas": count,
        }
        write_json(staging / SNAPSHOT_MARKER, info)
        sync_snapshot(staging)
        staging.chmod(0o755)
        staging.rename(target)
        sync_dir(target.parent)
    return info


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


def sync_snapshot(root: Path) -> None:
    for current, _, files in os.walk(root, topdown=False):
        directory = Path(current)
        for name in files:
            with (directory / name).open("rb") as stream:
                os.fsync(stream.fileno())
        sync_dir(directory)


def stage_incremental(
    spark: SparkSession, root: Path, directory: Path, manifest: dict[str, Any]
) -> dict[str, Any]:
    current = spark.table(f"{DB}.fact_cita")
    frames, _ = read_batch(spark, directory, manifest)
    model = create_model(frames, manifest["window"], spark, previous=current)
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
    require(
        expected == manifest["total_citas_in_oltp_at_cutoff"],
        "El total esperado no concilia con el OLTP. Verifica el orden y la continuidad de los lotes crudos.",
    )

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
        ("dim_profesional", "profesional_sk"),
        ("dim_servicio", "servicio_sk"),
        ("dim_fecha", "fecha_sk"),
    )
    for name, key in dimensions:
        dimension = retain_dimension(spark.table(f"{DB}.{name}"), model[name], key)
        write_table(name, dimension)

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
    return {"entries": entries, "expected": expected, "applied_rows": applied}


def document_batch(state_path: Path, info: dict[str, Any]) -> None:
    state = read_json(state_path)
    warehouse = state["warehouse"]
    batch = info["batch_id"]
    manifests = warehouse.setdefault("manifest_sha256_by_batch", {})
    previous = manifests.get(batch)
    require(
        previous is None or previous == info["sha256"],
        "El ID ya fue aplicado con otro manifiesto",
    )
    manifests[batch] = info["sha256"]
    if batch not in warehouse["applied_batches"]:
        warehouse["applied_batches"].append(batch)
    warehouse["pending_batches"] = [
        item for item in warehouse["pending_batches"] if item != batch
    ]
    if not info.get("obsolete"):
        warehouse.update(
            last_applied_batch_id=batch,
            last_applied_cambio_seq=info["cutoff"],
            last_applied_cutoff_ts_utc=info["cutoff_time"],
            updated_at_utc=datetime.now(timezone.utc).isoformat(),
        )
    write_json(state_path, state)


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

        expected = journal["expected"]
        require(
            spark.table(f"{DB}.fact_cita").count() == expected,
            "El total de hechos publicados no concilia",
        )
        require(
            spark.table(f"{DB}.v_citas").count() == expected,
            "La vista no conserva el grano de los hechos",
        )
        require(
            spark.table(f"{DB}.v_ultima_carga").first().lote == journal["batch_id"],
            "La marca de actualización no corresponde al lote publicado",
        )
        document_batch(state_path, journal)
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
    saved = state["warehouse"]
    extraction = state["extraction"]
    window = manifest["window"]
    upper = window["to_cambio_seq"]
    require(
        upper <= extraction["last_cambio_seq"],
        "El extractor todavía no ha confirmado este corte",
    )
    if batch in saved["applied_batches"]:
        digest = saved.get("manifest_sha256_by_batch", {}).get(batch)
        require(
            digest == checksum,
            "El lote aplicado no coincide con su manifiesto publicado",
        )
        require(
            spark.catalog.tableExists(f"{DB}.v_citas"),
            "Falta el catálogo asociado al estado del warehouse",
        )
        print(
            json.dumps({"lote": batch, "citas_aplicadas": 0, "estado": "ya_aplicado"})
        )
        return
    info = {
        "batch_id": batch,
        "sha256": checksum,
        "mode": manifest["mode"],
        "cutoff": upper,
        "cutoff_time": window["cutoff_ts_utc"],
        "completed": [],
    }
    if manifest["mode"] == "initial":
        require(saved["last_applied_batch_id"] is None, "Ya hay un histórico publicado")
        snapshot = prepare(
            spark, root / "medicitas_e2_initial", directory, manifest, checksum
        )
        info.update(
            entries=[], expected=snapshot["citas"], applied_rows=snapshot["citas"]
        )
    else:
        require(
            saved["last_applied_batch_id"] is not None, "Publica primero el histórico"
        )
        previous_cutoff = saved["last_applied_cambio_seq"]
        require(
            window["from_cambio_seq"] <= previous_cutoff,
            "Falta un lote anterior para cerrar la ventana",
        )
        previous_time = saved.get("last_applied_cutoff_ts_utc")
        older_same_cut = (
            upper == previous_cutoff
            and previous_time is not None
            and datetime.fromisoformat(info["cutoff_time"])
            <= datetime.fromisoformat(previous_time)
        )
        if upper < previous_cutoff or older_same_cut:
            document_batch(state_path, dict(info, obsolete=True))
            print(
                json.dumps(
                    {"lote": batch, "citas_aplicadas": 0, "estado": "corte_obsoleto"}
                )
            )
            return
        info.update(stage_incremental(spark, root, directory, manifest))
    write_json(marker, info)
    finish(spark, root, control, state_path, info, fail_after)
