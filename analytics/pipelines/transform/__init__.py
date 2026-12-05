"""Fase TRANSFORM del pipeline OLAP: modelo dimensional, rechazos y generación."""

from .generation import prepare, read_batch, stage_incremental
from .model import KEY, STATES, check_rows, create_model, foreign_key, retain_dimension
from .rejects import RejectCollector, build_metrics

__all__ = [
    "KEY",
    "STATES",
    "RejectCollector",
    "build_metrics",
    "check_rows",
    "create_model",
    "foreign_key",
    "prepare",
    "read_batch",
    "retain_dimension",
    "stage_incremental",
]
