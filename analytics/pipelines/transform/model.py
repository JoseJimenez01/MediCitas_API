"""Fase TRANSFORM: modelo dimensional y reglas de negocio de las citas.

Funciones trasladadas desde el antiguo ``warehouse.py`` sin cambios de lógica.
La publicación de los DataFrames resultantes vive en ``load.publish``.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import require

STATES = ("reservada", "atendida", "ausente", "cancelada", "reprogramada")
KEY = ["id_clinica", "id_cita"]


def check_rows(
    frame: DataFrame, key: list[str], mandatory: list[str], name: str
) -> None:
    null = F.lit(False)
    for column in mandatory:
        null = null | F.col(column).isNull()
    require(not frame.where(null).take(1), f"{name}: campos obligatorios nulos")
    duplicates = frame.groupBy(*key).count().where("count > 1")
    require(not duplicates.take(1), f"{name}: claves duplicadas ({', '.join(key)})")


def foreign_key(
    child: DataFrame, parent: DataFrame, key: list[str], description: str
) -> None:
    require(
        not child.join(parent.select(*key), key, "left_anti").take(1),
        f"Referencia ausente: {description}",
    )


def create_model(
    frames: dict[str, DataFrame],
    window: dict[str, Any],
    spark: SparkSession,
    previous: DataFrame | None = None,
) -> dict[str, DataFrame]:
    clinic = (
        frames["clinicas"]
        .select(
            "id_clinica",
            F.col("nombre").alias("clinica"),
            "identificador",
            "zona_horaria",
        )
        .withColumn("clinica_sk", F.concat_ws(":", F.lit("C"), "id_clinica"))
    )
    professional = (
        frames["profesionales"]
        .select(
            "id_clinica",
            "id_profesional",
            F.col("nombre_profesional").alias("profesional"),
            "id_especialidad",
            "especialidad",
            "activo",
            F.col("actualizado_en_utc").alias("actualizado_utc"),
        )
        .withColumn(
            "profesional_sk",
            F.concat_ws(":", F.lit("P"), "id_clinica", "id_profesional"),
        )
    )
    service = (
        frames["servicios"]
        .select(
            "id_clinica",
            "id_servicio",
            F.col("nombre").alias("servicio"),
            "id_especialidad",
            "especialidad",
            "duracion_min",
        )
        .withColumn(
            "servicio_sk", F.concat_ws(":", F.lit("S"), "id_clinica", "id_servicio")
        )
    )
    dims = {
        "dim_clinica": (clinic, ["id_clinica"]),
        "dim_profesional": (professional, ["id_clinica", "id_profesional"]),
        "dim_servicio": (service, ["id_clinica", "id_servicio"]),
    }
    zones = list(spark._jvm.java.time.ZoneId.getAvailableZoneIds())
    require(
        not clinic.where(~F.col("zona_horaria").isin(zones)).take(1),
        "La dimensión clínica contiene una zona horaria no reconocida por Spark",
    )
    for name, (frame, key) in dims.items():
        check_rows(frame, key, frame.columns, name)
    foreign_key(professional, clinic, ["id_clinica"], "profesional → clínica")
    foreign_key(service, clinic, ["id_clinica"], "servicio → clínica")

    cita = frames["citas"].select(
        "id_clinica",
        "id_cita",
        "id_cita_origen",
        "id_profesional",
        "id_servicio",
        "version",
        "cambio_seq",
        "creada_utc",
        F.col("hora_inicio_utc").alias("programada_utc"),
        F.col("hora_fin_utc").alias("fin_programado_utc"),
        F.col("actualizada_en_utc").alias("actualizada_utc"),
        "estado",
    )
    cita = cita.dropDuplicates() if previous is not None else cita
    grain = KEY + ["version"] if previous is not None else KEY
    check_rows(
        cita,
        grain,
        [name for name in cita.columns if name != "id_cita_origen"],
        "citas",
    )
    check_rows(cita, ["cambio_seq"], [], "secuencia de citas")
    require(
        not cita.where(
            (~F.col("estado").isin(*STATES))
            | (F.col("version") < 1)
            | (F.col("cambio_seq") <= window["from_cambio_seq"])
            | (F.col("cambio_seq") > window["to_cambio_seq"])
            | (F.col("fin_programado_utc") <= F.col("programada_utc"))
            | (F.col("id_cita_origen") == F.col("id_cita"))
        ).take(1),
        "Citas con estado, versión, corte, duración o vínculo de origen inválido",
    )
    foreign_key(cita, clinic, ["id_clinica"], "cita → clínica")
    foreign_key(
        cita, professional, ["id_clinica", "id_profesional"], "cita → profesional"
    )
    foreign_key(cita, service, ["id_clinica", "id_servicio"], "cita → servicio")
    if previous is not None:
        newest = Window.partitionBy(*KEY).orderBy(F.desc("version"))
        cita = (
            cita.withColumn("_orden", F.row_number().over(newest))
            .where("_orden = 1")
            .drop("_orden")
        )
    origins = cita.select("id_clinica", "id_cita_origen").where(
        "id_cita_origen IS NOT NULL"
    )
    identities = cita.select(*KEY)
    if previous is not None:
        identities = identities.unionByName(previous.select(*KEY))
    foreign_key(
        origins,
        identities.withColumnRenamed("id_cita", "id_cita_origen"),
        ["id_clinica", "id_cita_origen"],
        "reprogramación → cita original",
    )

    fact = (
        cita.join(
            clinic.select("id_clinica", "clinica_sk", "zona_horaria"), "id_clinica"
        )
        .join(
            professional.select("id_clinica", "id_profesional", "profesional_sk"),
            ["id_clinica", "id_profesional"],
        )
        .join(
            service.select("id_clinica", "id_servicio", "servicio_sk"),
            ["id_clinica", "id_servicio"],
        )
        .withColumns(
            {
                "creada_local": F.to_date(
                    F.from_utc_timestamp("creada_utc", F.col("zona_horaria"))
                ),
                "programada_local": F.to_date(
                    F.from_utc_timestamp("programada_utc", F.col("zona_horaria"))
                ),
                "anticipacion_horas": (
                    F.unix_micros("programada_utc") - F.unix_micros("creada_utc")
                )
                / F.lit(3_600_000_000),
            }
        )
        .withColumns(
            {
                "fecha_creacion_sk": F.date_format("creada_local", "yyyyMMdd").cast(
                    "int"
                ),
                "fecha_atencion_sk": F.date_format("programada_local", "yyyyMMdd").cast(
                    "int"
                ),
                "mes_atencion": F.date_format("programada_local", "yyyy-MM"),
            }
        )
    )
    dates = (
        fact.select(F.col("programada_local").alias("fecha"))
        .union(fact.select("creada_local"))
        .distinct()
        .withColumns(
            {
                "fecha_sk": F.date_format("fecha", "yyyyMMdd").cast("int"),
                "anio": F.year("fecha"),
                "mes": F.month("fecha"),
                "dia": F.dayofmonth("fecha"),
            }
        )
    )
    fact = fact.drop(
        "creada_local",
        "programada_local",
        "zona_horaria",
        "id_profesional",
        "id_servicio",
    )
    return {name: frame for name, (frame, _) in dims.items()} | {
        "dim_fecha": dates,
        "fact_cita": fact,
    }


def retain_dimension(
    previous: DataFrame, next_rows: DataFrame, technical_key: str
) -> DataFrame:
    unchanged = previous.join(
        next_rows.select(technical_key), technical_key, "left_anti"
    )
    return unchanged.unionByName(next_rows)
