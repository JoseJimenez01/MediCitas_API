"""CLI de la fase LOAD: publicar o recuperar un lote del warehouse."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from config import CONTROL_DIR, OLAP_RAW_DIR, WAREHOUSE_DIR, require
from load.publish import publish
from load.publication import initialize_locks, lock


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Publica o recupera lotes del warehouse."
    )
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--batch", help="ID de lote confirmado del extractor")
    selection.add_argument(
        "--recover", action="store_true", help="Completa una publicación interrumpida"
    )
    parser.add_argument("--raw", type=Path, default=OLAP_RAW_DIR)
    parser.add_argument("--warehouse", type=Path, default=WAREHOUSE_DIR)
    parser.add_argument("--control", type=Path, default=CONTROL_DIR)
    parser.add_argument(
        "--fail-after-partitions",
        type=int,
        default=0,
        help="Falla de prueba tras N particiones",
    )
    args = parser.parse_args()
    require(
        args.fail_after_partitions >= 0, "El número de particiones debe ser no negativo"
    )
    root = args.warehouse.resolve()
    control = args.control.resolve()
    initialize_locks(control)
    with lock(control / "pipeline.lock"):
        spark = (
            SparkSession.builder.appName("MediCitas Warehouse")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", root.as_uri())
            .enableHiveSupport()
            .getOrCreate()
        )
        try:
            publish(
                spark,
                root,
                args.raw.resolve(),
                control,
                args.batch,
                args.fail_after_partitions,
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
