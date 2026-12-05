"""Cobertura E2-4 y E2-5 con lotes sintéticos y Spark local.

Se ejecuta en la imagen de Airflow:
    docker compose run --rm --no-deps --entrypoint python airflow \
        -m unittest discover -s /opt/medicitas/tests/unit -p 'test_olap_e2_4_e2_5.py'
"""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from load.publish import finish
from load.publication import initialize_locks, write_json
from transform.generation import prepare, stage_incremental
from validate.window import journal_info

from olap_fixtures import cita, write_batch, write_state


class OlapE2E4E5Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-e2-4-5-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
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

    def _base(self, name: str) -> tuple[Path, Path, Path]:
        base = self.root / name
        base.mkdir(parents=True, exist_ok=True)
        return base, base / "control", base / "warehouse"

    def _publish(self, root: Path, control: Path, state_path: Path, info: dict) -> None:
        marker = control / "publishing.json"
        write_json(marker, info)
        finish(self.spark, root, control, state_path, info, 0)
        self.assertFalse(marker.exists())

    def test_historico_e_incremental_sin_recargar_particion_intacta(self) -> None:
        base, control, warehouse = self._base("historico_incremental")
        state_path = write_state(base, extraction_seq=20)
        initialize_locks(control)

        inicial_dir, inicial_manifest, inicial_checksum = write_batch(
            base,
            "batch_inicial",
            [
                cita(1, cambio_seq=1, dia=5),
                cita(2, cambio_seq=2, dia=5, mes=2),
            ],
            mode="initial",
            lower=0,
            upper=10,
            total=2,
        )
        snapshot = prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            inicial_dir,
            inicial_manifest,
            inicial_checksum,
            rejects_dir=base / "rejects",
        )
        info = journal_info("batch_inicial", inicial_manifest, inicial_checksum)
        info.update(entries=[], expected=snapshot["citas"], applied_rows=snapshot["citas"])
        self._publish(warehouse, control, state_path, info)
        self.assertEqual(self.spark.table("medicitas_olap.v_citas").count(), 2)

        inc_dir, inc_manifest, inc_checksum = write_batch(
            base,
            "batch_inc",
            [cita(3, cambio_seq=11, dia=5)],
            lower=10,
            upper=20,
            total=3,
        )
        inc_info = journal_info("batch_inc", inc_manifest, inc_checksum)
        inc_info.update(
            stage_incremental(
                self.spark, warehouse, inc_dir, inc_manifest, rejects_dir=base / "rejects"
            )
        )
        meses = [
            entry["month"]
            for entry in inc_info["entries"]
            if entry["table"] == "fact_cita"
        ]
        self.assertEqual(meses, ["2026-01"])
        self._publish(warehouse, control, state_path, inc_info)

        self.assertEqual(self.spark.table("medicitas_olap.v_citas").count(), 3)
        self.assertEqual(
            self.spark.table("medicitas_olap.v_ultima_carga").first()["lote"],
            "batch_inc",
        )
        estado = json.loads(state_path.read_text(encoding="utf-8"))["warehouse"]
        self.assertEqual(estado["last_applied_batch_id"], "batch_inc")
        self.assertEqual(estado["last_applied_cambio_seq"], 20)

    def test_version_antigua_no_revierte_estado_mas_reciente(self) -> None:
        base, control, warehouse = self._base("deduplicacion_inter_run")
        state_path = write_state(base, extraction_seq=10)
        initialize_locks(control)

        inicial_dir, inicial_manifest, inicial_checksum = write_batch(
            base,
            "batch_inicial_dedup",
            [cita(1, cambio_seq=1, dia=5)],
            mode="initial",
            lower=0,
            upper=10,
            total=1,
        )
        snapshot = prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            inicial_dir,
            inicial_manifest,
            inicial_checksum,
            rejects_dir=base / "rejects",
        )
        info = journal_info("batch_inicial_dedup", inicial_manifest, inicial_checksum)
        info.update(entries=[], expected=snapshot["citas"], applied_rows=snapshot["citas"])
        self._publish(warehouse, control, state_path, info)

        inc_dir, inc_manifest, inc_checksum = write_batch(
            base,
            "batch_dedup",
            [
                cita(1, cambio_seq=11, version=1, estado="cancelada", dia=5),
                cita(1, cambio_seq=12, version=2, estado="atendida", dia=5),
            ],
            lower=10,
            upper=20,
            total=1,
        )
        resultado = stage_incremental(
            self.spark, warehouse, inc_dir, inc_manifest, rejects_dir=base / "rejects"
        )
        fact_path = next(
            entry["location"].removeprefix("file:")
            for entry in resultado["entries"]
            if entry["table"] == "fact_cita"
        )
        fact = self.spark.read.parquet(fact_path)
        self.assertEqual(fact.count(), 1)
        fila = fact.first()
        self.assertEqual(fila["version"], 2)
        self.assertEqual(fila["estado"], "atendida")
        self.assertEqual(resultado["applied_rows"], 1)

    def test_rechazos_se_conservan_con_motivo_y_metricas(self) -> None:
        base, _, warehouse = self._base("rechazos")
        huergo = cita(3, cambio_seq=3, dia=5)
        huergo["id_profesional"] = 99
        batch_dir, manifest, checksum = write_batch(
            base,
            "batch_rechazos",
            [
                cita(1, cambio_seq=1, dia=5),
                cita(2, cambio_seq=2, estado="estado_no_existe", dia=5),
                huergo,
            ],
            mode="initial",
            lower=0,
            upper=10,
            total=3,
        )
        snapshot = prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            batch_dir,
            manifest,
            checksum,
            rejects_dir=base / "rejects",
        )
        metrics = snapshot["metrics"]
        self.assertEqual(metrics["leidos"]["citas"], 3)
        self.assertEqual(metrics["validos"]["citas"], 1)
        self.assertEqual(metrics["rechazados"]["total"], 2)
        self.assertEqual(snapshot["citas"], 1)

        rechazos = self.spark.read.parquet(str(base / "rejects" / "batch_rechazos"))
        self.assertEqual(rechazos.count(), 2)
        reglas = {row["regla"] for row in rechazos.collect()}
        self.assertEqual(reglas, {"cita_invalida", "fk_profesional"})
        for row in rechazos.collect():
            self.assertTrue(row["motivo_rechazo"])
            self.assertEqual(row["batch_id"], "batch_rechazos")

    def test_fechas_y_zona_horaria_se_normalizan(self) -> None:
        base, _, warehouse = self._base("zona_horaria")
        fila = cita(1, cambio_seq=1, dia=6, inicio_hour=3, fin_hour=3, fin_minute=30)
        fila["creada_utc"] = datetime(2026, 1, 6, 0, 0, tzinfo=timezone.utc)
        batch_dir, manifest, checksum = write_batch(
            base,
            "batch_zona",
            [fila],
            mode="initial",
            lower=0,
            upper=10,
            total=1,
        )
        prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            batch_dir,
            manifest,
            checksum,
            rejects_dir=base / "rejects",
        )
        fact = self.spark.read.parquet(str(warehouse / "medicitas_e2_initial" / "fact_cita"))
        row = fact.first()
        self.assertEqual(row["fecha_atencion_sk"], 20260105)
        self.assertEqual(row["mes_atencion"], "2026-01")
        self.assertAlmostEqual(row["anticipacion_horas"], 3.0)

    def test_sin_pandas_en_el_pipeline(self) -> None:
        pipelines = Path(__file__).resolve().parents[2] / "pipelines"
        for path in pipelines.rglob("*.py"):
            code = path.read_text(encoding="utf-8")
            self.assertNotIn("import pandas", code)
            self.assertNotIn("pd.", code)


if __name__ == "__main__":
    unittest.main()
