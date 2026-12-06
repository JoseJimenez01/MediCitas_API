"""Orquestación del pipeline OLAP: extracción → validación → transformación → carga → verificación.

Las cinco tareas están cableadas. Cada una reporta cantidades y tiempos por
XCom; ``verificar`` consulta los indicadores del periodo y escribe una línea en
``analytics/metrics/dag_runs.jsonl``.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.sdk import Param, dag, get_current_context, task

from config import CONTROL_DIR, OLAP_DATA_DIR, OLAP_RAW_DIR, WAREHOUSE_DIR
from extract.extractor import run_extraction
from extract.state import load_state, validate_batch_directory
from load.publish import document_batch, finish
from load.publication import initialize_locks, lock, read_json, write_json
from observability import write_run_metric
from spark import build_session
from transform.generation import prepare, stage_incremental
from validate.batch import load_manifest
from validate.window import classify_batch, journal_info

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}
DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


def _timed(payload: dict[str, Any], start: datetime, name: str) -> dict[str, Any]:
    end = datetime.now(timezone.utc)
    payload["tiempos"] = {
        **payload.get("tiempos", {}),
        name: {
            "inicio": start.isoformat(),
            "fin": end.isoformat(),
            "duracion_s": (end - start).total_seconds(),
        },
    }
    return payload


@dag(
    dag_id="medicitas_olap",
    description="Pipeline OLAP de MediCitas (E2-4, E2-5 y E2-6)",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "batch_id": Param(
            "", description="ID de lote para reprocesar; vacío extrae uno nuevo."
        ),
        "modo": Param(
            "auto", description="auto, initial o incremental (solo si no hay batch_id)."
        ),
        "periodo_desde": Param("", description="Fecha inicial de verificación (YYYY-MM-DD)."),
        "periodo_hasta": Param("", description="Fecha final exclusiva de verificación."),
    },
    tags=["olap", "etl", "spark"],
)
def medicitas_olap():
    @task
    def extraer() -> dict:
        """Extrae un lote nuevo o reutiliza el `batch_id` indicado en `conf`."""
        start = datetime.now(timezone.utc)
        params = get_current_context()["params"]
        batch_id = params.get("batch_id") or None
        if batch_id:
            return _timed(
                {"batch_id": batch_id, "modo": "reproceso", "omitido": True},
                start,
                "extraer",
            )

        initialize_locks(CONTROL_DIR)
        with lock(CONTROL_DIR / "pipeline.lock"):
            state = load_state(OLAP_DATA_DIR)
            modo = params.get("modo") or "auto"
            if modo == "auto":
                modo = (
                    "initial"
                    if state["extraction"].get("initial_cutoff_seq") is None
                    else "incremental"
                )
            result = run_extraction(mode=modo)
        return _timed(
            {
                "batch_id": result.batch_id,
                "modo": modo,
                "omitido": False,
                "leidos": result.row_counts,
            },
            start,
            "extraer",
        )

    @task
    def validar(extraccion: dict) -> dict:
        """Valida integridad del lote, ventana e idempotencia sin Spark."""
        start = datetime.now(timezone.utc)
        batch_id = extraccion["batch_id"]
        directory, manifest, checksum = load_manifest(OLAP_RAW_DIR, batch_id)
        validate_batch_directory(directory)
        state = load_state(OLAP_DATA_DIR)
        decision = classify_batch(state, manifest, batch_id, checksum)
        return _timed(
            {
                "batch_id": batch_id,
                "modo": extraccion.get("modo"),
                "checksum": checksum,
                "decision": decision["accion"],
                "manifest": manifest,
                "leidos": manifest.get("row_counts", {}),
                "window": manifest["window"],
                "tiempos": extraccion.get("tiempos", {}),
            },
            start,
            "validar",
        )

    @task
    def transformar_spark(validacion: dict) -> dict:
        """Genera el modelo dimensional, la cuarentena y el journal de publicación."""
        start = datetime.now(timezone.utc)
        batch_id = validacion["batch_id"]
        state_path = OLAP_DATA_DIR / "state" / "watermarks.json"
        marker = CONTROL_DIR / "publishing.json"
        initialize_locks(CONTROL_DIR)

        base = {
            "batch_id": batch_id,
            "modo": validacion.get("modo"),
            "tiempos": validacion.get("tiempos", {}),
            "metricas": {},
        }
        if marker.exists():
            journal = read_json(marker)
            return _timed(
                {**base, "batch_id": journal["batch_id"], "estado": "recuperar", "recuperar": True},
                start,
                "transformar_spark",
            )

        manifest = validacion["manifest"]
        checksum = validacion["checksum"]
        decision = validacion["decision"]
        info = journal_info(batch_id, manifest, checksum)
        if decision in ("ya_aplicado", "obsoleto"):
            if decision == "obsoleto":
                document_batch(state_path, dict(info, obsolete=True))
            return _timed(
                {**base, "estado": decision, "recuperar": False}, start, "transformar_spark"
            )

        spark = build_session("medicitas-olap-transform")
        try:
            directory = OLAP_RAW_DIR / batch_id
            if decision == "inicial":
                snapshot = prepare(
                    spark,
                    WAREHOUSE_DIR / "medicitas_e2_initial",
                    directory,
                    manifest,
                    checksum,
                )
                info.update(
                    entries=[],
                    expected=snapshot["citas"],
                    applied_rows=snapshot["citas"],
                    metrics=snapshot.get("metrics", {}),
                )
            else:
                info.update(stage_incremental(spark, WAREHOUSE_DIR, directory, manifest))
        finally:
            spark.stop()

        write_json(marker, info)
        return _timed(
            {
                **base,
                "estado": "generado",
                "recuperar": False,
                "expected": info["expected"],
                "metricas": info.get("metrics", {}),
            },
            start,
            "transformar_spark",
        )

    @task
    def cargar(transformacion: dict) -> dict:
        """Publica el journal con `finish()`, reanudando una publicación interrumpida."""
        start = datetime.now(timezone.utc)
        batch_id = transformacion["batch_id"]
        base = {
            "batch_id": batch_id,
            "modo": transformacion.get("modo"),
            "metricas": transformacion.get("metricas", {}),
            "tiempos": transformacion.get("tiempos", {}),
        }
        if transformacion["estado"] not in ("generado", "recuperar"):
            return _timed(
                {**base, "estado": transformacion["estado"], "saltado": True},
                start,
                "cargar",
            )

        state_path = OLAP_DATA_DIR / "state" / "watermarks.json"
        initialize_locks(CONTROL_DIR)
        journal = read_json(CONTROL_DIR / "publishing.json")
        spark = build_session("medicitas-olap-load")
        try:
            finish(spark, WAREHOUSE_DIR, CONTROL_DIR, state_path, journal, 0)
        finally:
            spark.stop()
        return _timed(
            {
                **base,
                "estado": "aplicado",
                "recuperar": transformacion.get("recuperar", False),
            },
            start,
            "cargar",
        )

    @task
    def verificar(carga: dict) -> dict:
        """Consulta indicadores del periodo y persiste las métricas de la ejecución."""
        start = datetime.now(timezone.utc)
        context = get_current_context()
        params = context["params"]
        desde = params.get("periodo_desde") or ""
        hasta = params.get("periodo_hasta") or ""
        for value in (desde, hasta):
            if value and not DATE.fullmatch(value):
                raise ValueError(f"Periodo inválido: {value!r}. Use YYYY-MM-DD.")

        filtros = ""
        if desde:
            filtros += (
                f" AND mes_atencion >= date_format(DATE '{desde}', 'yyyy-MM')"
                f" AND fecha_atencion >= DATE '{desde}'"
            )
        if hasta:
            filtros += (
                f" AND mes_atencion <= date_format(date_sub(DATE '{hasta}', 1), 'yyyy-MM')"
                f" AND fecha_atencion < DATE '{hasta}'"
            )
        query = f"""
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN estado = 'ausente' THEN 1 ELSE 0 END) AS ausentes,
                   SUM(CASE WHEN estado = 'atendida' THEN 1 ELSE 0 END) AS atendidas,
                   SUM(CASE WHEN estado = 'cancelada' THEN 1 ELSE 0 END) AS canceladas,
                   SUM(CASE WHEN estado IN ('reservada', 'atendida', 'ausente', 'cancelada')
                            THEN 1 ELSE 0 END) AS denominador_cancelacion,
                   AVG(CASE WHEN estado <> 'reprogramada' THEN anticipacion_horas END) AS anticipacion_horas
            FROM medicitas_olap.v_citas
            WHERE 1 = 1 {filtros}
        """

        spark = build_session("medicitas-olap-verify")
        try:
            row = spark.sql(query).first()
            ultima = spark.table("medicitas_olap.v_ultima_carga").first()
        finally:
            spark.stop()

        atendidas = int(row["atendidas"] or 0)
        ausentes = int(row["ausentes"] or 0)
        canceladas = int(row["canceladas"] or 0)
        denom_cancelacion = int(row["denominador_cancelacion"] or 0)
        indicadores = {
            "citas": int(row["total"] or 0),
            "ausentismo_pct": (
                100.0 * ausentes / (atendidas + ausentes)
                if atendidas + ausentes
                else None
            ),
            "cancelacion_pct": (
                100.0 * canceladas / denom_cancelacion if denom_cancelacion else None
            ),
            "anticipacion_horas": row["anticipacion_horas"],
            "ultima_carga": ultima["lote"] if ultima else None,
        }

        final = _timed(
            {
                **carga,
                "estado_final": carga["estado"],
                "indicadores": indicadores,
                "periodo": {"desde": desde, "hasta": hasta},
            },
            start,
            "verificar",
        )
        tiempos = final["tiempos"]
        inicio = tiempos["extraer"]["inicio"] if "extraer" in tiempos else start.isoformat()
        inicio_dt = datetime.fromisoformat(inicio)
        fin_dt = datetime.now(timezone.utc)
        write_run_metric(
            {
                "dag_run_id": context.get("run_id") or "manual",
                "dag_id": "medicitas_olap",
                "batch_id": carga["batch_id"],
                "modo": carga.get("modo"),
                "estado": final["estado_final"],
                "inicio": inicio,
                "fin": fin_dt.isoformat(),
                "duracion_total_s": (fin_dt - inicio_dt).total_seconds(),
                "tareas": tiempos,
                "metricas": carga.get("metricas", {}),
                "indicadores": indicadores,
                "periodo": final["periodo"],
                "params": {key: params.get(key) for key in (
                    "batch_id", "modo", "periodo_desde", "periodo_hasta"
                )},
            }
        )
        return final

    extraido = extraer()
    validado = validar(extraido)
    transformado = transformar_spark(validado)
    cargado = cargar(transformado)
    verificar(cargado)


medicitas_olap()
