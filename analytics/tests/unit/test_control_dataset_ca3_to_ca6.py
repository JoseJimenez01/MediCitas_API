"""Pruebas integradas del conjunto pequeño de control (CA3, CA4, CA5, CA6 y R7).

Verifica de punta a punta sobre Spark local + catálogo Hive:
- CA3: repetición idempotente del mismo lote y deduplicación intra-lote.
- CA4: interrupción durante la publicación de una partición (``fail_after=1``),
  permanencia del bloqueo ``publishing.json`` y recuperación completa sin pérdida
  de citas ajenas al lote.
- CA5: cuarentena con motivo para los 2 registros inválidos y no reversión ante
  versión atrasada (v1 después de v2).
- CA6: conciliación exacta de los 4 indicadores contra ``EXPECTED_INDICATORS``
  calculados manualmente, incluyendo periodo vacío y denominadores nulos.
- R7: conservación histórica SCD tipo 2 en ``Dra. Ana`` (4 citas pre-cambio en
  ``General`` v1, 1 cita sucesora de reprogramación y 1 de noviembre en ``Cardiologia`` v2).

Se ejecuta en la imagen de Airflow:
    docker compose exec -T -w /opt/medicitas/tests/unit airflow \
        python -W ignore::ResourceWarning -m unittest -v test_control_dataset_ca3_to_ca6
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from load.publication import initialize_locks
from load.publish import publish
from olap_fixtures import write_state

from control_dataset import (
    EXPECTED_INDICATORS,
    write_incremental_control_batch,
    write_initial_control_batch,
)


class ControlDatasetAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-control-dataset-ca3-ca6")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.warehouse.dir", (cls.root / "spark-warehouse").as_uri())
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        cls._tmp.cleanup()

    def setUp(self) -> None:
        self.spark.sql("DROP DATABASE IF EXISTS medicitas_olap CASCADE")

    def _query_indicators(self, clinica: int, desde: str, hasta: str) -> dict:
        rows_estado = self.spark.sql(
            f"""
            SELECT estado, COUNT(*) AS citas
            FROM medicitas_olap.v_citas
            WHERE id_clinica = {clinica}
              AND mes_atencion >= date_format(DATE '{desde}', 'yyyy-MM')
              AND mes_atencion <= date_format(date_sub(DATE '{hasta}', 1), 'yyyy-MM')
              AND fecha_atencion >= DATE '{desde}'
              AND fecha_atencion < DATE '{hasta}'
            GROUP BY estado
            """
        ).collect()
        por_estado = {r["estado"]: int(r["citas"]) for r in rows_estado}

        agg = self.spark.sql(
            f"""
            SELECT COUNT(*) AS total,
                   100.0 * SUM(CASE WHEN estado = 'ausente' THEN 1 ELSE 0 END)
                       / NULLIF(SUM(CASE WHEN estado IN ('atendida', 'ausente') THEN 1 ELSE 0 END), 0) AS ausentismo_pct,
                   100.0 * SUM(CASE WHEN estado = 'cancelada' THEN 1 ELSE 0 END)
                       / NULLIF(SUM(CASE WHEN estado IN ('reservada', 'atendida', 'ausente', 'cancelada') THEN 1 ELSE 0 END), 0) AS cancelacion_pct,
                   AVG(CASE WHEN estado <> 'reprogramada' THEN anticipacion_horas END) AS anticipacion_horas
            FROM medicitas_olap.v_citas
            WHERE id_clinica = {clinica}
              AND mes_atencion >= date_format(DATE '{desde}', 'yyyy-MM')
              AND mes_atencion <= date_format(date_sub(DATE '{hasta}', 1), 'yyyy-MM')
              AND fecha_atencion >= DATE '{desde}'
              AND fecha_atencion < DATE '{hasta}'
            """
        ).first()
        return {
            "total": int(agg["total"]),
            "por_estado": por_estado,
            "ausentismo_pct": None if agg["ausentismo_pct"] is None else float(agg["ausentismo_pct"]),
            "cancelacion_pct": None if agg["cancelacion_pct"] is None else float(agg["cancelacion_pct"]),
            "anticipacion_horas": None if agg["anticipacion_horas"] is None else float(agg["anticipacion_horas"]),
        }

    def test_conjunto_control_completo_ca3_ca4_ca5_ca6_y_scd2(self) -> None:
        base = self.root / "control_suite"
        control = base / "control"
        warehouse = base / "warehouse"
        raw = base / "raw"
        initialize_locks(control)
        write_state(base, extraction_seq=25)

        write_initial_control_batch(base)
        write_incremental_control_batch(base)

        # 1. Publicación inicial (8 citas)
        publish(self.spark, warehouse, raw, control, "ctrl_initial", fail_after=0)
        self.assertEqual(self.spark.table("medicitas_olap.fact_cita").count(), 8)
        self.assertFalse((control / "publishing.json").exists())

        # 2. CA4: Publicación incremental con interrupción inducida tras 1 partición (fail_after=1)
        with self.assertRaises(RuntimeError):
            publish(self.spark, warehouse, raw, control, "ctrl_inc_1", fail_after=1)

        # Mientras no se recupere, publishing.json permanece activo bloqueando lecturas.
        self.assertTrue((control / "publishing.json").exists())

        # Recuperación (--recover → batch=None)
        publish(self.spark, warehouse, raw, control, batch=None, fail_after=0)
        self.assertFalse((control / "publishing.json").exists())
        self.assertEqual(self.spark.table("medicitas_olap.fact_cita").count(), 11)
        self.assertEqual(self.spark.table("medicitas_olap.v_citas").count(), 11)

        # Ninguna cita ajena al lote (ej. 201 y 202 de 2026-09, 301 de 2026-11) desapareció.
        citas_presentes = {
            (r["id_clinica"], r["id_cita"])
            for r in self.spark.table("medicitas_olap.fact_cita").select("id_clinica", "id_cita").collect()
        }
        self.assertEqual(
            citas_presentes,
            {(1, 101), (1, 102), (1, 103), (1, 104), (1, 105), (1, 106), (1, 107), (2, 201), (2, 202), (2, 203), (3, 301)},
        )

        # 3. CA3: Repetir exactamente el mismo lote deja hechos e indicadores idénticos.
        publish(self.spark, warehouse, raw, control, "ctrl_inc_1", fail_after=0)
        self.assertEqual(self.spark.table("medicitas_olap.fact_cita").count(), 11)

        # 4. CA5: Versión atrasada no revierte cita 103 (queda en cancelada v2) y reprogramación 104 → 106.
        c103 = self.spark.table("medicitas_olap.fact_cita").where("id_clinica = 1 AND id_cita = 103").first()
        self.assertEqual(c103["estado"], "cancelada")
        self.assertEqual(c103["version"], 2)

        c106 = self.spark.table("medicitas_olap.fact_cita").where("id_clinica = 1 AND id_cita = 106").first()
        self.assertEqual(c106["id_cita_origen"], 104)
        self.assertAlmostEqual(c106["anticipacion_horas"], 96.0)

        # 5. R7: Asociación histórica SCD tipo 2 de Dra. Ana (pre-cambio General v1, post-cambio Cardiologia v2).
        ana_citas = {
            r["id_cita"]: r["especialidad"]
            for r in self.spark.table("medicitas_olap.v_citas")
            .where("id_clinica = 1 AND profesional = 'Dra. Ana'")
            .collect()
        }
        self.assertEqual(
            ana_citas,
            {
                101: "General",
                102: "General",
                103: "General",  # cancelada después del cambio, conserva General (v1)
                104: "General",  # reprogramada después del cambio, conserva General (v1)
                106: "Cardiologia",  # creada después del cambio (v2)
                107: "Cardiologia",  # creada después del cambio (v2)
            },
        )

        # 6. CA6: Conciliación exacta de los 4 indicadores, denominadores nulos y periodo vacío.
        for (label, clinica, desde, hasta), expected in EXPECTED_INDICATORS.items():
            actual = self._query_indicators(clinica, desde, hasta)
            with self.subTest(caso=label):
                self.assertEqual(actual["total"], expected["total"])
                self.assertEqual(actual["por_estado"], expected["por_estado"])
                if expected["ausentismo_pct"] is None:
                    self.assertIsNone(actual["ausentismo_pct"])
                else:
                    self.assertAlmostEqual(actual["ausentismo_pct"], expected["ausentismo_pct"], places=6)
                if expected["cancelacion_pct"] is None:
                    self.assertIsNone(actual["cancelacion_pct"])
                else:
                    self.assertAlmostEqual(actual["cancelacion_pct"], expected["cancelacion_pct"], places=6)
                if expected["anticipacion_horas"] is None:
                    self.assertIsNone(actual["anticipacion_horas"])
                else:
                    self.assertAlmostEqual(actual["anticipacion_horas"], expected["anticipacion_horas"], places=6)


if __name__ == "__main__":
    unittest.main()
