"""Generador sintético reproducible de datos de rendimiento para MediCitas OLAP (E2-12).

Produce un warehouse Parquet completo con el mismo esquema de ``medicitas_olap``
(``dim_clinica``, ``dim_profesional`` SCD tipo 2, ``dim_servicio``, ``dim_fecha`` y
``fact_cita`` particionada por ``mes_atencion``) a partir de volumen (``--rows``) y
semilla (``--seed``) configurables. Usa ``xxhash64`` de Spark para que el dataset
sea determinista independientemente del paralelismo.
"""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CLINIC_TEMPLATES = (
    ("Clinica San Jose Centro", "cr-sanjose-centro", "America/Costa_Rica"),
    ("Clinica Heredia Norte", "cr-heredia-norte", "America/Costa_Rica"),
    ("Centro Medico Escazu", "cr-escazu", "America/Costa_Rica"),
    ("Clinica Cartago Sur", "cr-cartago-sur", "America/Costa_Rica"),
    ("Clinica Ciudad de Panama", "pa-ciudad-panama", "America/Panama"),
    ("Clinica Antigua Guatemala", "gt-antigua", "America/Guatemala"),
)

SPECIALTIES = (
    (1, "Medicina General"),
    (2, "Pediatria"),
    (3, "Cardiologia"),
    (4, "Dermatologia"),
    (5, "Ginecologia"),
    (6, "Ortopedia"),
)


def build_benchmark_spark(app_name: str = "medicitas-benchmark-e2-12") -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def generate_performance_warehouse(
    spark: SparkSession,
    output_dir: Path,
    *,
    rows: int = 300_000,
    seed: int = 20261205,
    clinics: int = 4,
    months: int = 12,
    files_per_month: int = 4,
) -> dict[str, Any]:
    """Genera el warehouse Parquet sintético y devuelve sus metadatos."""
    if clinics < 3:
        raise ValueError("El conjunto de rendimiento debe incluir al menos 3 clínicas.")
    if months < 1 or months > 12:
        raise ValueError("months debe estar entre 1 y 12.")
    if rows < 100:
        raise ValueError("rows debe ser al menos 100.")

    output_dir = output_dir.resolve()
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # 1. dim_clinica
    clinic_rows = []
    for cid in range(1, clinics + 1):
        name, slug, tz = CLINIC_TEMPLATES[(cid - 1) % len(CLINIC_TEMPLATES)]
        if cid > len(CLINIC_TEMPLATES):
            name = f"{name} #{cid}"
            slug = f"{slug}-{cid}"
        clinic_rows.append((f"C:{cid}", cid, name, slug, tz))
    dim_clinica = spark.createDataFrame(
        clinic_rows,
        StructType(
            [
                StructField("clinica_sk", StringType(), False),
                StructField("id_clinica", IntegerType(), False),
                StructField("clinica", StringType(), False),
                StructField("identificador", StringType(), False),
                StructField("zona_horaria", StringType(), False),
            ]
        ),
    )

    # 2. dim_profesional (SCD tipo 2 con 12 profesionales por clínica)
    profs_per_clinic = 12
    begin_ts = datetime(1900, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    end_ts = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
    change_ts = datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc)
    prof_rows = []
    for cid in range(1, clinics + 1):
        for pid in range(1, profs_per_clinic + 1):
            esp_id, esp_name = SPECIALTIES[(pid - 1) % len(SPECIALTIES)]
            prof_name = f"Dr. C{cid}-P{pid:02d}"
            if cid == 1 and pid == 1:
                # Profesional con historial SCD tipo 2 (cambio de especialidad en julio 2026)
                prof_rows.append(
                    (
                        f"P:{cid}:{pid}:v1",
                        cid,
                        pid,
                        prof_name,
                        1,
                        "Medicina General",
                        True,
                        datetime(2026, 1, 1, tzinfo=timezone.utc),
                        1,
                        begin_ts,
                        change_ts,
                        False,
                    )
                )
                prof_rows.append(
                    (
                        f"P:{cid}:{pid}:v2",
                        cid,
                        pid,
                        prof_name,
                        3,
                        "Cardiologia",
                        True,
                        change_ts,
                        2,
                        change_ts,
                        end_ts,
                        True,
                    )
                )
            else:
                prof_rows.append(
                    (
                        f"P:{cid}:{pid}:v1",
                        cid,
                        pid,
                        prof_name,
                        esp_id,
                        esp_name,
                        True,
                        datetime(2026, 1, 1, tzinfo=timezone.utc),
                        1,
                        begin_ts,
                        end_ts,
                        True,
                    )
                )
    dim_profesional = spark.createDataFrame(
        prof_rows,
        StructType(
            [
                StructField("profesional_sk", StringType(), False),
                StructField("id_clinica", IntegerType(), False),
                StructField("id_profesional", IntegerType(), False),
                StructField("profesional", StringType(), False),
                StructField("id_especialidad", IntegerType(), False),
                StructField("especialidad", StringType(), False),
                StructField("activo", BooleanType(), False),
                StructField("actualizado_utc", TimestampType(), False),
                StructField("version_dim", IntegerType(), False),
                StructField("vigente_desde", TimestampType(), False),
                StructField("vigente_hasta", TimestampType(), False),
                StructField("es_actual", BooleanType(), False),
            ]
        ),
    )

    # 3. dim_servicio (6 servicios por clínica, uno por especialidad)
    servs_per_clinic = len(SPECIALTIES)
    serv_rows = []
    for cid in range(1, clinics + 1):
        for sid, (esp_id, esp_name) in enumerate(SPECIALTIES, start=1):
            serv_rows.append(
                (f"S:{cid}:{sid}", cid, sid, f"Consulta {esp_name}", esp_id, esp_name, 30)
            )
    dim_servicio = spark.createDataFrame(
        serv_rows,
        StructType(
            [
                StructField("servicio_sk", StringType(), False),
                StructField("id_clinica", IntegerType(), False),
                StructField("id_servicio", IntegerType(), False),
                StructField("servicio", StringType(), False),
                StructField("id_especialidad", IntegerType(), False),
                StructField("especialidad", StringType(), False),
                StructField("duracion_min", IntegerType(), False),
            ]
        ),
    )

    # 4. dim_fecha (diciembre 2025 a diciembre 2026)
    start_day = date(2025, 12, 1)
    end_day = date(2026, 12, 31)
    date_rows = []
    cur = start_day
    while cur <= end_day:
        date_rows.append((int(cur.strftime("%Y%m%d")), cur, cur.year, cur.month, cur.day))
        cur += timedelta(days=1)
    dim_fecha = spark.createDataFrame(
        date_rows,
        StructType(
            [
                StructField("fecha_sk", IntegerType(), False),
                StructField("fecha", DateType(), False),
                StructField("anio", IntegerType(), False),
                StructField("mes", IntegerType(), False),
                StructField("dia", IntegerType(), False),
            ]
        ),
    )

    # 5. fact_cita generada 100% en Spark con hashing determinista (xxhash64)
    base = spark.range(1, rows + 1, numPartitions=8).select(F.col("id").alias("seq"))
    h_clinic = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 1))), F.lit(clinics)) + 1
    h_prof = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 2))), F.lit(profs_per_clinic)) + 1
    h_serv = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 3))), F.lit(servs_per_clinic)) + 1
    h_month = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 4))), F.lit(months)) + 1
    h_day = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 5))), F.lit(28)) + 1
    h_hour = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 6))), F.lit(10)) + 13  # UTC 13-22
    h_lead_h = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 7))), F.lit(240)) + 2  # 2h..241h
    h_state = F.pmod(F.abs(F.xxhash64("seq", F.lit(seed + 8))), F.lit(100))

    estado = (
        F.when(h_state < 62, F.lit("atendida"))
        .when(h_state < 74, F.lit("ausente"))
        .when(h_state < 86, F.lit("cancelada"))
        .when(h_state < 94, F.lit("reservada"))
        .otherwise(F.lit("reprogramada"))
    )

    programada_date = F.make_date(F.lit(2026), h_month.cast("int"), h_day.cast("int"))
    programada_utc = F.to_timestamp(
        F.concat(
            F.date_format(programada_date, "yyyy-MM-dd"),
            F.lit(" "),
            F.lpad(h_hour.cast("string"), 2, "0"),
            F.lit(":00:00"),
        )
    )
    creada_utc = F.timestamp_seconds(
        F.unix_timestamp(programada_utc) - (h_lead_h * F.lit(3600))
    )
    fin_programado_utc = F.timestamp_seconds(F.unix_timestamp(programada_utc) + F.lit(1800))

    id_clinica_col = h_clinic.cast("int")
    id_prof_col = h_prof.cast("int")
    id_serv_col = h_serv.cast("int")

    prof_version = F.when(
        (id_clinica_col == 1)
        & (id_prof_col == 1)
        & (creada_utc >= F.to_timestamp(F.lit("2026-07-01 00:00:00"))),
        F.lit("v2"),
    ).otherwise(F.lit("v1"))

    fact_cita = base.select(
        id_clinica_col.alias("id_clinica"),
        F.col("seq").cast("int").alias("id_cita"),
        F.lit(None).cast("int").alias("id_cita_origen"),
        F.lit(1).cast("int").alias("version"),
        F.col("seq").cast("bigint").alias("cambio_seq"),
        F.concat_ws(":", F.lit("C"), id_clinica_col).alias("clinica_sk"),
        F.concat_ws(":", F.lit("P"), id_clinica_col, id_prof_col, prof_version).alias(
            "profesional_sk"
        ),
        F.concat_ws(":", F.lit("S"), id_clinica_col, id_serv_col).alias("servicio_sk"),
        F.date_format(F.to_date(creada_utc), "yyyyMMdd").cast("int").alias("fecha_creacion_sk"),
        F.date_format(programada_date, "yyyyMMdd").cast("int").alias("fecha_atencion_sk"),
        creada_utc.alias("creada_utc"),
        programada_utc.alias("programada_utc"),
        fin_programado_utc.alias("fin_programado_utc"),
        programada_utc.alias("actualizada_utc"),
        estado.alias("estado"),
        h_lead_h.cast("double").alias("anticipacion_horas"),
        F.date_format(programada_date, "yyyy-MM").alias("mes_atencion"),
    )

    dim_clinica.coalesce(1).write.mode("overwrite").parquet(str(output_dir / "dim_clinica"))
    dim_profesional.coalesce(1).write.mode("overwrite").parquet(
        str(output_dir / "dim_profesional")
    )
    dim_servicio.coalesce(1).write.mode("overwrite").parquet(str(output_dir / "dim_servicio"))
    dim_fecha.coalesce(1).write.mode("overwrite").parquet(str(output_dir / "dim_fecha"))
    (
        fact_cita.repartition(files_per_month, "mes_atencion")
        .write.mode("overwrite")
        .partitionBy("mes_atencion")
        .parquet(str(output_dir / "fact_cita"))
    )

    parquet_files = list((output_dir / "fact_cita").rglob("*.parquet"))
    total_bytes = sum(p.stat().st_size for p in output_dir.rglob("*.parquet"))
    meta = {
        "rows": rows,
        "seed": seed,
        "clinics": clinics,
        "specialties": len(SPECIALTIES),
        "professionals_per_clinic": profs_per_clinic,
        "services_per_clinic": servs_per_clinic,
        "months": months,
        "files_per_month": files_per_month,
        "fact_parquet_files": len(parquet_files),
        "total_parquet_bytes": total_bytes,
        "output_dir": str(output_dir),
    }
    (output_dir / "_BENCHMARK_META.json").write_text(
        json.dumps(meta, indent=2), encoding="utf-8"
    )
    return meta


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Genera un warehouse sintético reproducible para benchmark E2-12."
    )
    parser.add_argument("--rows", type=int, default=300_000)
    parser.add_argument("--seed", type=int, default=20261205)
    parser.add_argument("--clinics", type=int, default=4)
    parser.add_argument("--months", type=int, default=12)
    parser.add_argument("--files-per-month", type=int, default=4)
    parser.add_argument("--output", type=Path, default=Path("/tmp/medicitas_benchmark"))
    args = parser.parse_args()

    spark = build_benchmark_spark("medicitas-generate-benchmark-dataset")
    try:
        meta = generate_performance_warehouse(
            spark,
            args.output,
            rows=args.rows,
            seed=args.seed,
            clinics=args.clinics,
            months=args.months,
            files_per_month=args.files_per_month,
        )
        print(json.dumps(meta, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
