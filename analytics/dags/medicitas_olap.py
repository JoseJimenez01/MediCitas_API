"""Orquestación del pipeline OLAP: extracción → validación → transformación → carga → verificación.

Estado de esta iteración: ``extraer`` y ``validar`` están cableados; las tres
tareas restantes son paso-through para confirmar el grafo antes de implementar
la transformación Spark, la carga y las métricas en los siguientes commits.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task

from config import OLAP_DATA_DIR, OLAP_RAW_DIR
from extract.extractor import run_extraction
from extract.state import load_state, validate_batch_directory
from validate.batch import load_manifest
from validate.window import classify_batch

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
            "leidos": manifest.get("row_counts", {}),
            "window": manifest["window"],
        }

    @task
    def transformar_spark(validacion: dict) -> dict:
        """Paso-through: aquí se generará el modelo y la cuarentena con Spark."""
        return {
            "batch_id": validacion["batch_id"],
            "estado": "paso_through",
            "recibido": validacion["batch_id"],
        }

    @task
    def cargar(transformacion: dict) -> dict:
        """Paso-through: aquí se publicará el journal con `load.publish.finish`."""
        return {
            "batch_id": transformacion["batch_id"],
            "estado": "paso_through",
            "recibido": transformacion["batch_id"],
        }

    @task
    def verificar(carga: dict) -> dict:
        """Paso-through: aquí se registrarán conteos, tiempos y estado por ejecución."""
        params = get_current_context()["params"]
        return {
            "batch_id": carga["batch_id"],
            "estado": "paso_through",
            "periodo": [params.get("periodo_desde"), params.get("periodo_hasta")],
        }

    extraido = extraer()
    validado = validar(extraido)
    transformado = transformar_spark(validado)
    cargado = cargar(transformado)
    verificar(cargado)


medicitas_olap()
