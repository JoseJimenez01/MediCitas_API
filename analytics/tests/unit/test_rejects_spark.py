"""Pruebas unitarias de la cuarentena Spark (sin stack levantado).

Se ejecutan en la imagen de Airflow, que ya trae PySpark y Java:
    docker compose run --rm --no-deps --entrypoint python airflow \
        -m unittest discover -s /opt/medicitas/tests/unit -p 'test_rejects_spark.py'
"""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from transform.model import check_rows, create_model, foreign_key
from transform.rejects import RejectCollector, build_metrics

ZONA = "America/Costa_Rica"
WINDOW = {"from_cambio_seq": 0, "to_cambio_seq": 10, "cutoff_ts_utc": "2026-01-05T00:00:00+00:00"}


def _ts(hour: int) -> datetime:
    return datetime(2026, 1, 5, hour, 0, tzinfo=timezone.utc)


CLINICAS_SCHEMA = StructType(
    [
        StructField("id_clinica", IntegerType(), False),
        StructField("nombre", StringType(), False),
        StructField("identificador", StringType(), False),
        StructField("zona_horaria", StringType(), False),
    ]
)
PROFESIONALES_SCHEMA = StructType(
    [
        StructField("id_clinica", IntegerType(), False),
        StructField("id_profesional", IntegerType(), False),
        StructField("nombre_profesional", StringType(), False),
        StructField("id_especialidad", IntegerType(), False),
        StructField("especialidad", StringType(), False),
        StructField("activo", BooleanType(), False),
        StructField("actualizado_en_utc", TimestampType(), False),
    ]
)
SERVICIOS_SCHEMA = StructType(
    [
        StructField("id_clinica", IntegerType(), False),
        StructField("id_servicio", IntegerType(), False),
        StructField("id_especialidad", IntegerType(), False),
        StructField("especialidad", StringType(), False),
        StructField("nombre", StringType(), False),
        StructField("duracion_min", IntegerType(), False),
    ]
)
CITAS_SCHEMA = StructType(
    [
        StructField("id_clinica", IntegerType(), False),
        StructField("id_cita", IntegerType(), False),
        StructField("id_cita_origen", IntegerType(), True),
        StructField("id_profesional", IntegerType(), False),
        StructField("id_servicio", IntegerType(), False),
        StructField("creada_utc", TimestampType(), False),
        StructField("hora_inicio_utc", TimestampType(), False),
        StructField("hora_fin_utc", TimestampType(), False),
        StructField("estado", StringType(), False),
        StructField("motivo_cancelada", StringType(), True),
        StructField("version", IntegerType(), False),
        StructField("actualizada_en_utc", TimestampType(), False),
        StructField("cambio_seq", LongType(), False),
    ]
)


class RejectSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-reject-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _frames(self, estados: tuple[str, ...]) -> dict:
        clinicas = self.spark.createDataFrame(
            [(1, "Clínica Central", "CEN-1", ZONA)], CLINICAS_SCHEMA
        )
        profesionales = self.spark.createDataFrame(
            [(1, 1, "Dra. Uno", 1, "General", True, _ts(0))], PROFESIONALES_SCHEMA
        )
        servicios = self.spark.createDataFrame(
            [(1, 1, 1, "General", "Consulta", 30)], SERVICIOS_SCHEMA
        )
        citas = self.spark.createDataFrame(
            [
                (
                    1,
                    idx + 1,
                    None,
                    1,
                    1,
                    _ts(0),
                    _ts(10),
                    datetime(2026, 1, 5, 10, 30, tzinfo=timezone.utc),
                    estado,
                    None,
                    1,
                    _ts(1),
                    idx + 1,
                )
                for idx, estado in enumerate(estados)
            ],
            CITAS_SCHEMA,
        )
        return {
            "clinicas": clinicas,
            "profesionales": profesionales,
            "servicios": servicios,
            "citas": citas,
        }

    def test_check_rows_modo_estricto_y_cuarentena(self) -> None:
        frame = self.spark.createDataFrame(
            [(1, 1), (1, 1), (2, None), (3, 3)], "id_clinica int, id_cita int"
        )
        with self.assertRaises(ValueError):
            check_rows(frame, ["id_clinica", "id_cita"], ["id_cita"], "citas")

        with TemporaryDirectory() as tmp:
            collector = RejectCollector(self.spark, "batch_check", Path(tmp))
            valid = check_rows(
                frame, ["id_clinica", "id_cita"], ["id_cita"], "citas", collector
            )
            summary = collector.summary()
            self.assertEqual(valid.count(), 1)
            self.assertEqual(summary["total"], 3)
            self.assertEqual(summary["por_entidad"]["citas"], 3)
            self.assertIn("citas:nulos_obligatorios", summary["por_regla"])
            self.assertIn("citas:clave_duplicada", summary["por_regla"])
            self.assertIsNotNone(collector.write())

    def test_foreign_key_cuarentena_y_parquet_con_motivo(self) -> None:
        child = self.spark.createDataFrame(
            [(1, 1), (2, 2)], "id_clinica int, id_cita int"
        )
        parent = self.spark.createDataFrame([(1,)], "id_clinica int")
        with self.assertRaises(ValueError):
            foreign_key(child, parent, ["id_clinica"], "cita → clínica")

        with TemporaryDirectory() as tmp:
            collector = RejectCollector(self.spark, "batch_fk", Path(tmp))
            valid = foreign_key(
                child, parent, ["id_clinica"], "cita → clínica", collector, "fk_clinica"
            )
            self.assertEqual(valid.count(), 1)
            path = collector.write()
            self.assertIsNotNone(path)
            stored = self.spark.read.parquet(str(path))
            self.assertEqual(stored.count(), 1)
            for column in ("entidad", "regla", "motivo_rechazo", "batch_id", "rechazado_en_utc"):
                self.assertIn(column, stored.columns)
            row = stored.first()
            self.assertEqual(row["regla"], "fk_clinica")
            self.assertEqual(row["batch_id"], "batch_fk")
            self.assertIn("Referencia ausente", row["motivo_rechazo"])

    def test_create_model_descarta_estado_invalido_y_reporta_metricas(self) -> None:
        frames = self._frames(("reservada", "estado_no_existe"))
        with TemporaryDirectory() as tmp:
            collector = RejectCollector(self.spark, "batch_model", Path(tmp))
            model = create_model(frames, WINDOW, self.spark, rejects=collector)
            summary = collector.summary()

            self.assertEqual(model["fact_cita"].count(), 1)
            self.assertEqual(summary["por_entidad"].get("citas"), 1)
            self.assertIn("citas:cita_invalida", summary["por_regla"])
            self.assertIsNotNone(collector.write())

            metrics = build_metrics(
                {"citas": 2, "clinicas": 1, "profesionales": 1, "servicios": 1},
                summary,
                1,
            )
            self.assertEqual(metrics["leidos"]["citas"], 2)
            self.assertEqual(metrics["validos"]["citas"], 1)
            self.assertEqual(metrics["rechazados"]["total"], 1)
            self.assertEqual(metrics["aplicados"], 1)

    def test_sin_pandas_en_transform_y_load(self) -> None:
        pipelines = Path(__file__).resolve().parents[2] / "pipelines"
        for path in (pipelines / "transform").glob("*.py"):
            code = path.read_text(encoding="utf-8")
            self.assertNotIn("import pandas", code)
            self.assertNotIn("pd.", code)
        code = (pipelines / "load" / "publish.py").read_text(encoding="utf-8")
        self.assertNotIn("import pandas", code)
        self.assertNotIn("pd.", code)


if __name__ == "__main__":
    unittest.main()
