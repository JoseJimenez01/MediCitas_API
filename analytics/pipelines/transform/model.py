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
SCD2_BEGIN_OF_TIME = "1900-01-01 00:00:00"
SCD2_END_OF_TIME = "9999-12-31 23:59:59"
SCD2_TRACKED_ATTRIBUTES = ("profesional", "id_especialidad", "especialidad", "activo")
DIM_PROFESIONAL_COLUMNS = (
    "profesional_sk",
    "id_clinica",
    "id_profesional",
    "profesional",
    "id_especialidad",
    "especialidad",
    "activo",
    "actualizado_utc",
    "version_dim",
    "vigente_desde",
    "vigente_hasta",
    "es_actual",
)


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
    duplicados = frame.join(duplicate_keys, key, "left_semi").select(*frame.columns)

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
    huerfanos = child.join(parent.select(*key), key, "left_anti").select(*child.columns)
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
    return child.join(parent.select(*key), key, "left_semi").select(*child.columns)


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


def validate_scd2_profesional(dim_prof: DataFrame) -> DataFrame:
    """Valida los invariantes SCD tipo 2 de ``dim_profesional`` antes de publicar.

    Comprueba:
    - sin nulos obligatorios y ``profesional_sk`` único;
    - ``(id_clinica, id_profesional, version_dim)`` único con ``version_dim >= 1``;
    - intervalos estrictamente positivos ``vigente_desde < vigente_hasta``;
    - exactamente una fila ``es_actual = true`` por ``(id_clinica, id_profesional)``
      con ``vigente_hasta == SCD2_END_OF_TIME`` (y las cerradas con fin menor);
    - cero solapamientos entre intervalos de una misma clave de negocio.
    """
    dim_prof = check_rows(
        dim_prof, ["profesional_sk"], list(DIM_PROFESIONAL_COLUMNS), "dim_profesional"
    )
    dim_prof = check_rows(
        dim_prof,
        ["id_clinica", "id_profesional", "version_dim"],
        [],
        "dim_profesional (versión)",
    )
    end_ts = F.to_timestamp(F.lit(SCD2_END_OF_TIME))

    invalid_bounds = dim_prof.where(
        (F.col("version_dim") < 1)
        | (F.col("vigente_desde") >= F.col("vigente_hasta"))
        | (F.col("es_actual") & (F.col("vigente_hasta") != end_ts))
        | (~F.col("es_actual") & (F.col("vigente_hasta") >= end_ts))
    )
    if invalid_bounds.take(1):
        raise ValueError(
            "dim_profesional SCD2 inválida: versión o límites de vigencia inconsistentes"
        )

    actual_counts = (
        dim_prof.groupBy("id_clinica", "id_profesional")
        .agg(F.sum(F.when(F.col("es_actual"), 1).otherwise(0)).alias("actuales"))
        .where(F.col("actuales") != 1)
    )
    if actual_counts.take(1):
        raise ValueError(
            "dim_profesional SCD2 inválida: cada profesional debe tener exactamente una versión actual"
        )

    order_window = Window.partitionBy("id_clinica", "id_profesional").orderBy(
        "vigente_desde", "version_dim"
    )
    overlaps = (
        dim_prof.withColumn("_prev_hasta", F.lag("vigente_hasta").over(order_window))
        .where(F.col("_prev_hasta").isNotNull() & (F.col("_prev_hasta") > F.col("vigente_desde")))
    )
    if overlaps.take(1):
        raise ValueError(
            "dim_profesional SCD2 inválida: existen intervalos de vigencia solapados"
        )
    return dim_prof


def evolve_dim_profesional_scd2(
    incoming: DataFrame,
    previous: DataFrame | None = None,
) -> DataFrame:
    """Construye o evoluciona ``dim_profesional`` bajo SCD tipo 2.

    - Carga inicial (``previous is None``): asigna ``version_dim = 1``, clave
      sustituta estable ``P:<id_clinica>:<id_profesional>:v1`` e intervalo
      ``[1900-01-01 00:00:00, 9999-12-31 23:59:59)``.
    - Carga incremental: conserva intactas las versiones cerradas y las actuales
      sin cambios en los atributos rastreados (``profesional``, ``id_especialidad``,
      ``especialidad``, ``activo``). Cuando un atributo cambia, cierra la versión
      activa en ``actualizado_utc`` (asegurando intervalo estrictamente positivo) y
      abre ``version_dim + 1`` con ``es_actual = true``.
    """
    begin_ts = F.to_timestamp(F.lit(SCD2_BEGIN_OF_TIME))
    end_ts = F.to_timestamp(F.lit(SCD2_END_OF_TIME))

    def _sk(clinica_col, prof_col, version_col):
        return F.concat_ws(
            ":", F.lit("P"), clinica_col, prof_col, F.concat(F.lit("v"), version_col)
        )

    if previous is None:
        initial = (
            incoming.withColumn("version_dim", F.lit(1).cast("int"))
            .withColumn(
                "profesional_sk",
                _sk(F.col("id_clinica"), F.col("id_profesional"), F.col("version_dim")),
            )
            .withColumn("vigente_desde", begin_ts)
            .withColumn("vigente_hasta", end_ts)
            .withColumn("es_actual", F.lit(True))
            .select(*DIM_PROFESIONAL_COLUMNS)
        )
        return validate_scd2_profesional(initial)

    prev = previous.select(*DIM_PROFESIONAL_COLUMNS)
    historical = prev.where(~F.col("es_actual"))
    current_active = prev.where(F.col("es_actual"))

    joined = current_active.alias("old").join(
        incoming.alias("new"),
        (F.col("old.id_clinica") == F.col("new.id_clinica"))
        & (F.col("old.id_profesional") == F.col("new.id_profesional")),
        "full_outer",
    )

    same_attributes = F.lit(True)
    for attr in SCD2_TRACKED_ATTRIBUTES:
        same_attributes = same_attributes & F.col(f"old.{attr}").eqNullSafe(
            F.col(f"new.{attr}")
        )

    # Filas actuales sin cambios o no presentes en el snapshot entrante: se preservan intactas.
    unchanged = joined.where(
        F.col("old.id_profesional").isNotNull()
        & (F.col("new.id_profesional").isNull() | same_attributes)
    ).select(*[F.col(f"old.{col}").alias(col) for col in DIM_PROFESIONAL_COLUMNS])

    # Profesionales que nunca existieron en la dimensión previa: nacen en versión 1.
    brand_new = (
        joined.where(F.col("old.id_profesional").isNull())
        .select(
            F.col("new.id_clinica").alias("id_clinica"),
            F.col("new.id_profesional").alias("id_profesional"),
            F.col("new.profesional").alias("profesional"),
            F.col("new.id_especialidad").alias("id_especialidad"),
            F.col("new.especialidad").alias("especialidad"),
            F.col("new.activo").alias("activo"),
            F.col("new.actualizado_utc").alias("actualizado_utc"),
        )
        .withColumn("version_dim", F.lit(1).cast("int"))
        .withColumn(
            "profesional_sk",
            _sk(F.col("id_clinica"), F.col("id_profesional"), F.col("version_dim")),
        )
        .withColumn("vigente_desde", begin_ts)
        .withColumn("vigente_hasta", end_ts)
        .withColumn("es_actual", F.lit(True))
        .select(*DIM_PROFESIONAL_COLUMNS)
    )

    # Profesionales con cambio real en algún atributo rastreado: cerrar versión previa y abrir nueva.
    changed = joined.where(
        F.col("old.id_profesional").isNotNull()
        & F.col("new.id_profesional").isNotNull()
        & ~same_attributes
    )
    cutoff_ts = F.when(
        F.col("new.actualizado_utc") > F.col("old.vigente_desde"),
        F.col("new.actualizado_utc"),
    ).otherwise(F.col("old.vigente_desde") + F.expr("INTERVAL 1 MICROSECOND"))

    closed_old = changed.select(
        F.col("old.profesional_sk").alias("profesional_sk"),
        F.col("old.id_clinica").alias("id_clinica"),
        F.col("old.id_profesional").alias("id_profesional"),
        F.col("old.profesional").alias("profesional"),
        F.col("old.id_especialidad").alias("id_especialidad"),
        F.col("old.especialidad").alias("especialidad"),
        F.col("old.activo").alias("activo"),
        F.col("old.actualizado_utc").alias("actualizado_utc"),
        F.col("old.version_dim").alias("version_dim"),
        F.col("old.vigente_desde").alias("vigente_desde"),
        cutoff_ts.alias("vigente_hasta"),
        F.lit(False).alias("es_actual"),
    )

    next_version = (F.col("old.version_dim") + F.lit(1)).cast("int")
    opened_new = changed.select(
        _sk(F.col("new.id_clinica"), F.col("new.id_profesional"), next_version).alias(
            "profesional_sk"
        ),
        F.col("new.id_clinica").alias("id_clinica"),
        F.col("new.id_profesional").alias("id_profesional"),
        F.col("new.profesional").alias("profesional"),
        F.col("new.id_especialidad").alias("id_especialidad"),
        F.col("new.especialidad").alias("especialidad"),
        F.col("new.activo").alias("activo"),
        F.col("new.actualizado_utc").alias("actualizado_utc"),
        next_version.alias("version_dim"),
        cutoff_ts.alias("vigente_desde"),
        end_ts.alias("vigente_hasta"),
        F.lit(True).alias("es_actual"),
    )

    combined = (
        historical.unionByName(unchanged)
        .unionByName(closed_old)
        .unionByName(opened_new)
        .unionByName(brand_new)
    )
    return validate_scd2_profesional(combined)


def create_model(
    frames: dict[str, DataFrame],
    window: dict[str, Any],
    spark: SparkSession,
    previous: DataFrame | None = None,
    rejects: RejectCollector | None = None,
    previous_dim_profesional: DataFrame | None = None,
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

    incoming_professional = frames["profesionales"].select(
        "id_clinica",
        "id_profesional",
        F.col("nombre_profesional").alias("profesional"),
        "id_especialidad",
        "especialidad",
        "activo",
        F.col("actualizado_en_utc").alias("actualizado_utc"),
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

    clinic = check_rows(clinic, ["id_clinica"], clinic.columns, "dim_clinica", rejects)
    incoming_professional = check_rows(
        incoming_professional,
        ["id_clinica", "id_profesional"],
        incoming_professional.columns,
        "dim_profesional",
        rejects,
    )
    service = check_rows(
        service, ["id_clinica", "id_servicio"], service.columns, "dim_servicio", rejects
    )

    incoming_professional = foreign_key(
        incoming_professional,
        clinic,
        ["id_clinica"],
        "profesional → clínica",
        rejects,
        "fk_clinica",
    )
    service = foreign_key(
        service, clinic, ["id_clinica"], "servicio → clínica", rejects, "fk_clinica"
    )

    professional = evolve_dim_profesional_scd2(
        incoming_professional, previous_dim_profesional
    )
    professional_keys = professional.select("id_clinica", "id_profesional").distinct()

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
        professional_keys,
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

    # Asociación histórica SCD tipo 2 mediante el instante de negocio ``creada_utc``.
    # Si la cita ya existía en ``fact_cita``, preserva su ``profesional_sk`` previo para
    # que los cambios de estado posteriores no la muevan a una nueva versión dimensional.
    prof_versions = professional.select(
        F.col("id_clinica").alias("_p_id_clinica"),
        F.col("id_profesional").alias("_p_id_profesional"),
        F.col("profesional_sk").alias("_resolved_profesional_sk"),
        F.col("vigente_desde").alias("_p_vigente_desde"),
        F.col("vigente_hasta").alias("_p_vigente_hasta"),
    )
    fact = (
        cita.join(
            clinic.select("id_clinica", "clinica_sk", "zona_horaria"), "id_clinica"
        )
        .join(
            prof_versions,
            (F.col("id_clinica") == F.col("_p_id_clinica"))
            & (F.col("id_profesional") == F.col("_p_id_profesional"))
            & (F.col("creada_utc") >= F.col("_p_vigente_desde"))
            & (F.col("creada_utc") < F.col("_p_vigente_hasta")),
            "left",
        )
        .drop(
            "_p_id_clinica",
            "_p_id_profesional",
            "_p_vigente_desde",
            "_p_vigente_hasta",
        )
    )
    if previous is not None:
        prev_prof = previous.select(
            *KEY, F.col("profesional_sk").alias("_prev_profesional_sk")
        )
        fact = (
            fact.join(prev_prof, KEY, "left")
            .withColumn(
                "profesional_sk",
                F.coalesce(
                    F.col("_prev_profesional_sk"), F.col("_resolved_profesional_sk")
                ),
            )
            .drop("_prev_profesional_sk", "_resolved_profesional_sk")
        )
    else:
        fact = fact.withColumnRenamed("_resolved_profesional_sk", "profesional_sk")

    fact = _quarantine_or_raise(
        fact,
        F.col("profesional_sk").isNull(),
        "citas",
        "scd2_vigencia_profesional",
        "Cita sin versión vigente en dim_profesional para el instante de creación",
        rejects,
    )

    fact = (
        fact.join(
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
    return {
        "dim_clinica": clinic,
        "dim_profesional": professional,
        "dim_servicio": service,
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
