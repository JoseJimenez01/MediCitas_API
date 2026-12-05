"""Reglas de ventana, corte e idempotencia entre el extraction y el warehouse.

Funciones puras: no leen Parquet ni abren Spark. El CLI y el DAG las usan para
decidir si un lote se publica, se descarta por obsoleto o ya fue aplicado.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from config import require

Accion = Literal["ya_aplicado", "inicial", "incremental", "obsoleto"]


def journal_info(batch_id: str, manifest: dict[str, Any], checksum: str) -> dict[str, Any]:
    """Estado inicial del diario `publishing.json` para un lote."""
    window = manifest["window"]
    return {
        "batch_id": batch_id,
        "sha256": checksum,
        "mode": manifest["mode"],
        "cutoff": int(window["to_cambio_seq"]),
        "cutoff_time": window["cutoff_ts_utc"],
        "completed": [],
    }


def classify_batch(
    state: dict[str, Any],
    manifest: dict[str, Any],
    batch_id: str,
    checksum: str,
) -> dict[str, Any]:
    """Clasifica un lote válido contra el estado compartido de watermarks.

    Devuelve ``{"accion": ...}`` y, para los incrementos, el último corte ya
    aplicado. Las excepciones detienen la publicación antes de escribir nada.
    """
    saved = state["warehouse"]
    extraction = state["extraction"]
    window = manifest["window"]
    upper = int(window["to_cambio_seq"])
    require(
        upper <= int(extraction["last_cambio_seq"]),
        "El extractor todavía no ha confirmado este corte",
    )

    if batch_id in saved["applied_batches"]:
        digest = saved.get("manifest_sha256_by_batch", {}).get(batch_id)
        require(
            digest == checksum,
            "El lote aplicado no coincide con su manifiesto publicado",
        )
        return {"accion": "ya_aplicado"}

    if manifest["mode"] == "initial":
        require(saved["last_applied_batch_id"] is None, "Ya hay un histórico publicado")
        return {"accion": "inicial"}

    require(
        saved["last_applied_batch_id"] is not None, "Publica primero el histórico"
    )
    previous_cutoff = int(saved["last_applied_cambio_seq"])
    require(
        int(window["from_cambio_seq"]) <= previous_cutoff,
        "Falta un lote anterior para cerrar la ventana",
    )

    previous_time = saved.get("last_applied_cutoff_ts_utc")
    older_same_cut = (
        upper == previous_cutoff
        and previous_time is not None
        and datetime.fromisoformat(str(window["cutoff_ts_utc"]))
        <= datetime.fromisoformat(str(previous_time))
    )
    if upper < previous_cutoff or older_same_cut:
        return {"accion": "obsoleto"}

    return {"accion": "incremental", "previous_cutoff": previous_cutoff}
