"""Modulo de extraccion incremental por lotes y gestion de estado (E2-1, E2-2, E2-3)."""

from .extractor import ExtractionFaultError, ExtractionResult, run_extraction
from .schemas import ENTITY_SCHEMAS, SCHEMA_VERSION
from .state import (
    DEFAULT_STATE_TEMPLATE,
    BatchManifestError,
    list_pending_warehouse_batches,
    list_ready_batches,
    load_state,
    mark_batch_applied,
    validate_batch_directory,
)

__all__ = [
    "BatchManifestError",
    "DEFAULT_STATE_TEMPLATE",
    "ENTITY_SCHEMAS",
    "ExtractionFaultError",
    "ExtractionResult",
    "SCHEMA_VERSION",
    "list_pending_warehouse_batches",
    "list_ready_batches",
    "load_state",
    "mark_batch_applied",
    "run_extraction",
    "validate_batch_directory",
]
