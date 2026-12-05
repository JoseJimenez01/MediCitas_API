"""Transforma los lotes crudos de la extraccion OLAP a tablas Parquet.

Los lotes `COMPLETE` se leen de `/opt/medicitas/olap/raw/` (volumen `olap_data`,
compartido con `olap-extractor`, Spark y el metastore) y se publican en
`/opt/medicitas/olap/curated/` usando PySpark 3.5.10.
"""

# Transformador heredado (raw -> curated). Su integración con la extracción y con
# la publicación al datawarehouse está pendiente; ver docs/OLAP.md.

from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task

RAW_DIR = Path("/opt/medicitas/olap/raw")
CURATED_DIR = Path("/opt/medicitas/olap/curated")
TABLES = ("citas", "clinicas", "servicios", "profesionales")


@dag(
    dag_id="olap_raw_to_curated",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["olap", "pyspark"],
)
def olap_raw_to_curated():
    @task
    def transform_ready_batches() -> str:
        import json

        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col, row_number
        from pyspark.sql.window import Window

        ready = []
        for manifest in sorted(RAW_DIR.glob("*/_MANIFEST.json")):
            try:
                if json.loads(manifest.read_text()).get("status") == "COMPLETE":
                    ready.append(manifest.parent)
            except (OSError, ValueError):
                continue

        if not ready:
            return "sin lotes COMPLETE; nada que transformar"

        spark = (
            SparkSession.builder.master("local[*]")
            .appName("medicitas-raw-to-curated")
            .getOrCreate()
        )
        try:
            for batch in ready:
                for table in TABLES:
                    source = batch / f"{table}.parquet"
                    if not source.exists():
                        continue
                    frame = spark.read.parquet(str(source))
                    if table == "citas":
                        # Ultima version confirmada por cita dentro del lote.
                        window = Window.partitionBy("id_clinica", "id_cita").orderBy(
                            col("version").desc()
                        )
                        frame = (
                            frame.withColumn("_rn", row_number().over(window))
                            .filter(col("_rn") == 1)
                            .drop("_rn")
                        )
                    frame.write.mode("overwrite").parquet(
                        str(CURATED_DIR / table)
                    )
            return f"lotes procesados: {len(ready)}"
        finally:
            spark.stop()

    transform_ready_batches()


olap_raw_to_curated()
