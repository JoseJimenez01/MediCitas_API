"""Orquestación del pipeline OLAP: extracción → validación → transformación → carga → verificación.

Estado de esta iteración: ``extraer``, ``validar``, ``transformar_spark`` y
``cargar`` están cableados. ``verificar`` sigue como paso-through hasta la
siguiente entrega (métricas y consulta de indicadores).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task

from config import CONTROL_DIR, OLAP_DATA_DIR, OLAP_RAW_DIR, WAREHOUSE_DIR
from extract.extractor import run_extraction
from extract.state import load_state, validate_batch_directory
from load.publish import document_batch, finish
from load.publication import initialize_locks, read_json, write_json
from spark import build_session
from transform.generation import prepare, stage_incremental
from validate.batch import load_manifest
from validate.window import classify_batch, journal_info

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}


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
        params = get_current_context()["params"]
        batch_id = params.get("batch_id") or None
        if batch_id:
            return {"batch_id": batch_id, "modo": "reproceso", "omitido": True}

        state = load_state(OLAP_DATA_DIR)
        modo = params.get("modo") or "auto"
        if modo == "auto":
            modo = (
                "initial"
                if state["extraction"].get("initial_cutoff_seq") is None
                else "incremental"
            )
        result = run_extraction(mode=modo)
        return {
            "batch_id": result.batch_id,
            "modo": modo,
            "omitido": False,
            "leidos": result.row_counts,
        }

    @task
    def validar(extraccion: dict) -> dict:
        """Valida integridad del lote, ventana e idempotencia sin Spark."""
        batch_id = extraccion["batch_id"]
        directory, manifest, checksum = load_manifest(OLAP_RAW_DIR, batch_id)
        validate_batch_directory(directory)
        state = load_state(OLAP_DATA_DIR)
        decision = classify_batch(state, manifest, batch_id, checksum)
        return {
            "batch_id": batch_id,
            "checksum": checksum,
            "decision": decision["accion"],
            "manifest": manifest,
            "leidos": manifest.get("row_counts", {}),
            "window": manifest["window"],
        }

    @task
    def transformar_spark(validacion: dict) -> dict:
        """Genera el modelo dimensional, la cuarentena y el journal de publicación."""
        batch_id = validacion["batch_id"]
        state_path = OLAP_DATA_DIR / "state" / "watermarks.json"
        marker = CONTROL_DIR / "publishing.json"
        initialize_locks(CONTROL_DIR)

        if marker.exists():
            journal = read_json(marker)
            return {
                "batch_id": journal["batch_id"],
                "estado": "recuperar",
                "recuperar": True,
            }

        manifest = validacion["manifest"]
        checksum = validacion["checksum"]
        decision = validacion["decision"]
        info = journal_info(batch_id, manifest, checksum)
        if decision in ("ya_aplicado", "obsoleto"):
            if decision == "obsoleto":
                document_batch(state_path, dict(info, obsolete=True))
            return {"batch_id": batch_id, "estado": decision, "recuperar": False}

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
        return {
            "batch_id": batch_id,
            "estado": "generado",
            "recuperar": False,
            "expected": info["expected"],
            "metricas": info.get("metrics", {}),
        }

    @task
    def cargar(transformacion: dict) -> dict:
        """Publica el journal con `finish()`, reanudando una publicación interrumpida."""
        batch_id = transformacion["batch_id"]
        if transformacion["estado"] not in ("generado", "recuperar"):
            return {"batch_id": batch_id, "estado": transformacion["estado"], "saltado": True}

        state_path = OLAP_DATA_DIR / "state" / "watermarks.json"
        initialize_locks(CONTROL_DIR)
        journal = read_json(CONTROL_DIR / "publishing.json")
        spark = build_session("medicitas-olap-load")
        try:
            finish(spark, WAREHOUSE_DIR, CONTROL_DIR, state_path, journal, 0)
        finally:
            spark.stop()
        return {
            "batch_id": batch_id,
            "estado": "aplicado",
            "recuperar": transformacion.get("recuperar", False),
        }

    @task
    def verificar(carga: dict) -> dict:
        """Paso-through: aquí se registrarán conteos, tiempos y estado por ejecución."""
        params = get_current_context()["params"]
        return {
            "batch_id": carga["batch_id"],
            "estado": "paso_through",
            "periodo": [params.get("periodo_desde"), params.get("periodo_hasta")],
            "carga": carga["estado"],
        }

    extraido = extraer()
    validado = validar(extraido)
    transformado = transformar_spark(validado)
    cargado = cargar(transformado)
    verificar(cargado)


medicitas_olap()
