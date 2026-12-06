"""Cuarentena de registros rechazados durante la transformación Spark.

Los registros no se descartan sin rastro: se escriben en Parquet con la entidad,
la regla incumplida, el motivo, el lote y la marca de tiempo. El pipeline puede
continuar con los válidos y las métricas explican la diferencia origen ↔ destino.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import reduce
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config import REJECTS_DIR

REASON_COLUMNS = ("entidad", "regla", "motivo_rechazo", "batch_id", "rechazado_en_utc")


class RejectCollector:
    """Acumula DataFrames de rechazos y los persiste como Parquet por lote."""

    def __init__(self, spark, batch_id: str, output_dir: Path | None = None) -> None:
        self.spark = spark
        self.batch_id = batch_id
        self.output_dir = Path(output_dir or REJECTS_DIR) / batch_id
        self._parts: list[DataFrame] = []

    def add(self, entity: str, rule: str, reason: str, frame: DataFrame) -> None:
        """Añade las filas de ``frame`` como rechazadas, si las hay."""
        if frame is None or not frame.take(1):
            return
        stamped = (
            frame.withColumn("entidad", F.lit(entity))
            .withColumn("regla", F.lit(rule))
            .withColumn("motivo_rechazo", F.lit(reason))
            .withColumn("batch_id", F.lit(self.batch_id))
            .withColumn(
                "rechazado_en_utc", F.lit(datetime.now(timezone.utc).isoformat())
            )
        )
        self._parts.append(stamped)

    def _union(self) -> DataFrame | None:
        if not self._parts:
            return None
        return reduce(
            lambda left, right: left.unionByName(right, allowMissingColumns=True),
            self._parts,
        )

    def summary(self) -> dict[str, Any]:
        """Cantidades totales, por entidad y por regla incumplida."""
        frame = self._union()
        if frame is None:
            return {"total": 0, "por_entidad": {}, "por_regla": {}}
        por_entidad: dict[str, int] = {}
        por_regla: dict[str, int] = {}
        for row in frame.groupBy("entidad", "regla").count().collect():
            entity, rule, count = row["entidad"], row["regla"], row["count"]
            por_entidad[entity] = por_entidad.get(entity, 0) + count
            por_regla[f"{entity}:{rule}"] = count
        return {
            "total": sum(por_entidad.values()),
            "por_entidad": por_entidad,
            "por_regla": por_regla,
        }

    def write(self) -> Path | None:
        """Persiste la cuarentena en ``<rejects_dir>/<batch_id>/``."""
        frame = self._union()
        if frame is None:
            return None
        frame.write.mode("overwrite").parquet(str(self.output_dir))
        return self.output_dir


def build_metrics(
    leidos: dict[str, int],
    reject_summary: dict[str, Any],
    aplicados: int | None = None,
) -> dict[str, Any]:
    """Métricas leídas/válidas/rechazadas (y aplicadas cuando ya se publicó)."""
    rejected = reject_summary["por_entidad"]
    metrics = {
        "leidos": dict(leidos),
        "rechazados": reject_summary,
        "validos": {
            entity: max(0, count - rejected.get(entity, 0))
            for entity, count in leidos.items()
        },
    }
    if aplicados is not None:
        metrics["aplicados"] = aplicados
    return metrics
