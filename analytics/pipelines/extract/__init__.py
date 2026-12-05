"""API pública de la fase EXTRACT (E2-1, E2-2, E2-3).

Los símbolos se importan de forma diferida: así `load.publish` puede usar
`extract.state` desde una imagen Spark que no tiene `psycopg`/`pyarrow`.
"""

from __future__ import annotations

from importlib import import_module

_MODULES = {
    "ExtractionFaultError": "extractor",
    "ExtractionResult": "extractor",
    "run_extraction": "extractor",
    "SCHEMA_VERSION": "schemas",
    "ENTITY_SCHEMAS": "schemas",
    "DEFAULT_STATE_TEMPLATE": "state",
    "BatchManifestError": "state",
    "list_pending_warehouse_batches": "state",
    "list_ready_batches": "state",
    "load_state": "state",
    "mark_batch_applied": "state",
    "validate_batch_directory": "state",
}

__all__ = sorted(_MODULES)


def __getattr__(name: str):
    module_name = _MODULES.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(import_module(f".{module_name}", __name__), name)
