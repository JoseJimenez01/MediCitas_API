"""Sesión Spark compartida por las tareas del DAG.

La configuración por entorno permite ejecutar el DAG contra el clúster real o
con `local[*]` y un metastore Derby aislado durante las pruebas.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from config import WAREHOUSE_DIR

MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
METASTORE_URI = os.environ.get(
    "MEDICITAS_HIVE_METASTORE_URI", "thrift://hive-metastore:9083"
)
DERBY_DIR = os.environ.get("MEDICITAS_DERBY_DIR")


def build_session(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(MASTER)
        .config("spark.sql.warehouse.dir", WAREHOUSE_DIR.as_uri())
        .config("spark.sql.session.timeZone", "UTC")
    )
    if METASTORE_URI:
        builder = builder.config("spark.hadoop.hive.metastore.uris", METASTORE_URI)
    if DERBY_DIR:
        builder = builder.config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:{DERBY_DIR};create=true",
        )
    return builder.enableHiveSupport().getOrCreate()
