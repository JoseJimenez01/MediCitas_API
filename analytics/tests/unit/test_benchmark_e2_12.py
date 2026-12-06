"""Prueba automatizada del experimento reproducible de optimización (E2-12 / R6 / CA8).

Verifica que el generador determinista y el benchmark se reproducen sin errores,
conservan equivalencia exacta entre Baseline y Optimizada en al menos 3 corridas,
activan ``PartitionFilters`` en la variante optimizada y no dependen de pandas.

Se ejecuta en la imagen de Airflow:
    docker compose exec -T -w /opt/medicitas/tests/unit airflow \
        python -W ignore::ResourceWarning -m unittest -v test_benchmark_e2_12
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from benchmark.run_benchmark import render_markdown, run_benchmark


class BenchmarkE212Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-benchmark-e2-12-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        cls._tmp.cleanup()

    def test_benchmark_reproducible_equivalente_y_con_poda_de_particiones(self) -> None:
        report = run_benchmark(
            self.spark,
            self.root / "bench_data",
            rows=2400,
            seed=20261205,
            clinics=3,
            months=12,
            files_per_month=2,
            runs=3,
            warmup=1,
            clinica=1,
            desde="2026-10-01",
            hasta="2026-11-01",
            regenerate=True,
        )
        self.assertTrue(report["equivalence_verified"])
        self.assertEqual(report["dataset"]["rows"], 2400)
        self.assertEqual(report["dataset"]["clinics"], 3)
        self.assertEqual(report["baseline"]["runs"], 3)
        self.assertEqual(report["optimized"]["runs"], 3)
        self.assertGreater(report["result_total_citas"], 0)
        self.assertFalse(report["plans"]["baseline_has_partition_filter"])
        self.assertTrue(report["plans"]["optimized_has_partition_filter"])

        # Reproducir con la misma semilla debe producir exactamente el mismo volumen filtrado.
        repeat = run_benchmark(
            self.spark,
            self.root / "bench_data_repeat",
            rows=2400,
            seed=20261205,
            clinics=3,
            months=12,
            files_per_month=2,
            runs=3,
            warmup=0,
            clinica=1,
            desde="2026-10-01",
            hasta="2026-11-01",
            regenerate=True,
        )
        self.assertEqual(report["result_total_citas"], repeat["result_total_citas"])
        self.assertEqual(report["sample_rows"], repeat["sample_rows"])

        markdown = render_markdown(report)
        self.assertIn("PartitionFilters:", markdown)
        self.assertIn("Verificación de equivalencia", markdown)

    def test_sin_pandas_en_benchmark(self) -> None:
        bench_dir = Path(__file__).resolve().parents[2] / "benchmark"
        for path in bench_dir.glob("*.py"):
            code = path.read_text(encoding="utf-8")
            self.assertNotIn("import pandas", code)
            self.assertNotIn("pd.", code)


if __name__ == "__main__":
    unittest.main()
