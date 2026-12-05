"""Fase TRANSFORM: modelo dimensional y reglas de negocio de las citas.

Las reglas sobre datos de origen desvían las filas inválidas a un
``RejectCollector``; cuando no se pasa colector se comportan de forma estricta
y lanzan ``ValueError``. La publicación de los DataFrames resultantes vive en
``load.publish``.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .rejects import RejectCollector

STATES = ("reservada", "atendida", "ausente", "cancelada", "reprogramada")
KEY = ["id_clinica", "id_cita"]


def check_rows(
    frame: DataFrame,
    key: list[str],
    mandatory: list[str],
    name: str,
    rejects: RejectCollector | None = None,
) -> DataFrame:
    null = F.lit(False)
    for column in mandatory:
        null = null | F.col(column).isNull()
    nulos = frame.where(null)
    duplicate_keys = frame.groupBy(*key).count().where("count > 1").select(*key)
    duplicados = frame.join(duplicate_keys, key, "left_semi")

    if not nulos.take(1) and not duplicados.take(1):
        return frame
    if rejects is None:
        raise ValueError(f"{name}: campos obligatorios nulos o claves duplicadas")

    rejects.add(name, "nulos_obligatorios", f"{name}: campos obligatorios nulos", nulos)
    rejects.add(
        name,
        "clave_duplicada",
        f"{name}: claves duplicadas ({', '.join(key)})",
        duplicados,
    )
    return frame.subtract(nulos).subtract(duplicados)


def foreign_key(
    child: DataFrame,
    parent: DataFrame,
    key: list[str],
    description: str,
    rejects: RejectCollector | None = None,
    rule: str | None = None,
) -> DataFrame:
    huerfanos = child.join(parent.select(*key), key, "left_anti")
    if not huerfanos.take(1):
        return child
    if rejects is None:
        raise ValueError(f"Referencia ausente: {description}")
    rejects.add(
        "citas" if "cita" in description else description.split("→")[0].strip(),
        rule or "fk",
        f"Referencia ausente: {description}",
        huerfanos,
    )
    return child.subtract(huerfanos)


def _quarantine_or_raise(
    frame: DataFrame,
    condition,
    entity: str,
    rule: str,
    reason: str,
    rejects: RejectCollector | None,
) -> DataFrame:
    invalid = frame.where(condition)
    if not invalid.take(1):
        return frame
    if rejects is None:
        raise ValueError(reason)
    rejects.add(entity, rule, reason, invalid)
    return frame.subtract(invalid)


def create_model(
    frames: dict[str, DataFrame],
    window: dict[str, Any],
    spark: SparkSession,
    previous: DataFrame | None = None,
    rejects: RejectCollector | None = None,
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
    zones = list(spark._jvm.java.time.ZoneId.getAvailableZoneIds())
    clinic = _quarantine_or_raise(
        clinic,
        ~F.col("zona_horaria").isin(zones),
        "clinicas",
        "zona_horaria_invalida",
        "La dimensión clínica contiene una zona horaria no reconocida por Spark",
        rejects,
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
    for name, (frame, key) in dims.items():
        frame = check_rows(frame, key, frame.columns, name, rejects)
        dims[name] = (frame, key)
    clinic = dims["dim_clinica"][0]
    professional = dims["dim_profesional"][0]
    service = dims["dim_servicio"][0]

    professional = foreign_key(
        professional, clinic, ["id_clinica"], "profesional → clínica", rejects, "fk_clinica"
    )
    service = foreign_key(
        service, clinic, ["id_clinica"], "servicio → clínica", rejects, "fk_clinica"
    )
    dims["dim_profesional"] = (professional, ["id_clinica", "id_profesional"])
    dims["dim_servicio"] = (service, ["id_clinica", "id_servicio"])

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
    if previous is not None:
        cita = cita.dropDuplicates()
    grain = KEY + ["version"] if previous is not None else KEY
    cita = check_rows(
        cita,
        grain,
        [name for name in cita.columns if name != "id_cita_origen"],
        "citas",
        rejects,
    )
    cita = check_rows(cita, ["cambio_seq"], [], "secuencia de citas", rejects)
    cita = _quarantine_or_raise(
        cita,
        (~F.col("estado").isin(*STATES))
        | (F.col("version") < 1)
        | (F.col("cambio_seq") <= window["from_cambio_seq"])
        | (F.col("cambio_seq") > window["to_cambio_seq"])
        | (F.col("fin_programado_utc") <= F.col("programada_utc"))
        | (F.col("id_cita_origen") == F.col("id_cita")),
        "citas",
        "cita_invalida",
        "Citas con estado, versión, corte, duración o vínculo de origen inválido",
        rejects,
    )
    cita = foreign_key(cita, clinic, ["id_clinica"], "cita → clínica", rejects, "fk_clinica")
    cita = foreign_key(
        cita,
        professional,
        ["id_clinica", "id_profesional"],
        "cita → profesional",
        rejects,
        "fk_profesional",
    )
    cita = foreign_key(
        cita,
        service,
        ["id_clinica", "id_servicio"],
        "cita → servicio",
        rejects,
        "fk_servicio",
    )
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
    origins = foreign_key(
        origins,
        identities.withColumnRenamed("id_cita", "id_cita_origen"),
        ["id_clinica", "id_cita_origen"],
        "reprogramación → cita original",
        rejects,
        "fk_reprogramacion",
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
