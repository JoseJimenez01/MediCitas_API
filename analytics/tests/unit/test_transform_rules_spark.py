"""Pruebas unitarias granulares de reglas Spark, cuarentena y particiones (E2-4, E2-5, E2-8, CA5).

Se ejecuta en la imagen de Airflow:
    docker compose exec -T -w /opt/medicitas/tests/unit airflow \
        python -W ignore::ResourceWarning -m unittest -v test_transform_rules_spark
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from load.publication import initialize_locks, write_json
from load.publish import finish
from transform.generation import prepare, stage_incremental
from transform.model import create_model
from transform.rejects import RejectCollector
from validate.window import journal_info

from olap_fixtures import cita, ts, write_batch, write_state


class TransformRulesSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-transform-rules-tests")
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

    def _prepare_one_bad_cita(self, name: str, bad_cita: dict, *, upper: int = 10) -> tuple[dict, list[dict]]:
        base, _, warehouse = self._base(name)
        good = cita(1, cambio_seq=1, dia=5)
        batch_dir, manifest, checksum = write_batch(
            base,
            f"batch_{name}",
            [good, bad_cita],
            mode="initial",
            lower=0,
            upper=upper,
            total=2,
        )
        info = prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            batch_dir,
            manifest,
            checksum,
            rejects_dir=base / "rejects",
        )
        rejects_path = base / "rejects" / f"batch_{name}"
        rejected_rows = (
            [r.asDict() for r in self.spark.read.parquet(str(rejects_path)).collect()]
            if rejects_path.exists()
            else []
        )
        return info, rejected_rows

    # ------------------------------------------------------------------
    # 1. Zonas horarias y cruce de fin de mes local (E2-5)
    # ------------------------------------------------------------------

    def test_cruce_fin_de_mes_en_zona_horaria_local_asigna_mes_anterior(self) -> None:
        base, _, warehouse = self._base("tz_fin_mes")
        # 2026-10-01 02:00 UTC en America/Costa_Rica (UTC-6) es 2026-09-30 20:00 local -> mes 2026-09.
        c = cita(1, cambio_seq=1, dia=1, mes=10, inicio_hour=2, fin_hour=2, fin_minute=30)
        c["creada_utc"] = datetime(2026, 9, 30, 18, 0, tzinfo=timezone.utc)
        batch_dir, manifest, checksum = write_batch(
            base, "b_tz_mes", [c], mode="initial", lower=0, upper=10, total=1, zona="America/Costa_Rica"
        )
        prepare(self.spark, warehouse / "medicitas_e2_initial", batch_dir, manifest, checksum, rejects_dir=base / "rejects")
        row = self.spark.read.parquet(str(warehouse / "medicitas_e2_initial" / "fact_cita")).first()
        self.assertEqual(row["fecha_atencion_sk"], 20260930)
        self.assertEqual(row["mes_atencion"], "2026-09")
        self.assertAlmostEqual(row["anticipacion_horas"], 8.0)

    def test_zona_horaria_panama_utc_menos_5(self) -> None:
        base, _, warehouse = self._base("tz_panama")
        # 2026-05-02 04:00 UTC en America/Panama (UTC-5) es 2026-05-01 23:00 local.
        c = cita(1, cambio_seq=1, dia=2, mes=5, inicio_hour=4, fin_hour=4, fin_minute=30)
        c["creada_utc"] = datetime(2026, 5, 1, 20, 0, tzinfo=timezone.utc)
        batch_dir, manifest, checksum = write_batch(
            base, "b_tz_pa", [c], mode="initial", lower=0, upper=10, total=1, zona="America/Panama"
        )
        prepare(self.spark, warehouse / "medicitas_e2_initial", batch_dir, manifest, checksum, rejects_dir=base / "rejects")
        row = self.spark.read.parquet(str(warehouse / "medicitas_e2_initial" / "fact_cita")).first()
        self.assertEqual(row["fecha_atencion_sk"], 20260501)
        self.assertEqual(row["mes_atencion"], "2026-05")

    def test_zona_horaria_invalida_va_a_cuarentena_y_falla_en_modo_estricto(self) -> None:
        base, _, _ = self._base("tz_invalida")
        batch_dir, manifest, _ = write_batch(
            base,
            "b_tz_bad",
            [cita(1, cambio_seq=1)],
            mode="initial",
            lower=0,
            upper=10,
            total=1,
            zona="Mars/Olympus",
        )
        frames = {
            entity: self.spark.read.parquet(str(batch_dir / f"{entity}.parquet"))
            for entity in ("clinicas", "profesionales", "servicios", "citas")
        }
        with self.assertRaises(ValueError):
            create_model(frames, manifest["window"], self.spark, rejects=None)

        collector = RejectCollector(self.spark, "b_tz_bad", base / "rejects")
        model = create_model(frames, manifest["window"], self.spark, rejects=collector)
        self.assertEqual(model["dim_clinica"].count(), 0)
        self.assertEqual(model["fact_cita"].count(), 0)
        summary = collector.summary()
        self.assertIn("clinicas:zona_horaria_invalida", summary["por_regla"])
        self.assertIsNotNone(collector.write())

    # ------------------------------------------------------------------
    # 2. Cada regla de validación de citas y FKs en cuarentena (E2-5, CA5)
    # ------------------------------------------------------------------

    def test_rechaza_estado_invalido(self) -> None:
        info, rejected = self._prepare_one_bad_cita("bad_estado", cita(2, cambio_seq=2, estado="inexistente"))
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_version_menor_que_uno(self) -> None:
        info, rejected = self._prepare_one_bad_cita("bad_version", cita(2, cambio_seq=2, version=0))
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_cambio_seq_menor_o_igual_al_limite_inferior(self) -> None:
        info, rejected = self._prepare_one_bad_cita("bad_seq_low", cita(2, cambio_seq=0))
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_cambio_seq_mayor_al_limite_superior(self) -> None:
        info, rejected = self._prepare_one_bad_cita("bad_seq_high", cita(2, cambio_seq=11), upper=10)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_duracion_cero_o_negativa(self) -> None:
        bad = cita(2, cambio_seq=2, inicio_hour=10, fin_hour=10, fin_minute=0)
        info, rejected = self._prepare_one_bad_cita("bad_duracion", bad)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_autoreferencia_de_reprogramacion(self) -> None:
        bad = cita(2, cambio_seq=2, id_cita_origen=2)
        info, rejected = self._prepare_one_bad_cita("bad_self_origin", bad)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["cita_invalida"])

    def test_rechaza_fk_clinica_inexistente(self) -> None:
        bad = cita(2, cambio_seq=2)
        bad["id_clinica"] = 99
        info, rejected = self._prepare_one_bad_cita("bad_fk_clinica", bad)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["fk_clinica"])

    def test_rechaza_fk_profesional_inexistente(self) -> None:
        bad = cita(2, cambio_seq=2, id_profesional=99)
        info, rejected = self._prepare_one_bad_cita("bad_fk_prof", bad)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["fk_profesional"])

    def test_rechaza_fk_servicio_inexistente(self) -> None:
        bad = cita(2, cambio_seq=2)
        bad["id_servicio"] = 99
        info, rejected = self._prepare_one_bad_cita("bad_fk_serv", bad)
        self.assertEqual(info["citas"], 1)
        self.assertEqual([r["regla"] for r in rejected], ["fk_servicio"])

    def test_rechaza_cambio_seq_duplicado(self) -> None:
        base, _, warehouse = self._base("dup_seq")
        batch_dir, manifest, checksum = write_batch(
            base,
            "b_dup_seq",
            [cita(1, cambio_seq=5), cita(2, cambio_seq=5), cita(3, cambio_seq=6)],
            mode="initial",
            lower=0,
            upper=10,
            total=3,
        )
        info = prepare(self.spark, warehouse / "medicitas_e2_initial", batch_dir, manifest, checksum, rejects_dir=base / "rejects")
        self.assertEqual(info["citas"], 1)
        self.assertEqual(info["metrics"]["rechazados"]["total"], 2)

    def test_rechaza_fk_reprogramacion_huerfana(self) -> None:
        base, _, _ = self._base("bad_fk_reprog")
        batch_dir, manifest, _ = write_batch(
            base,
            "b_bad_reprog",
            [cita(1, cambio_seq=1), cita(2, cambio_seq=2, id_cita_origen=999)],
            mode="initial",
            lower=0,
            upper=10,
            total=2,
        )
        frames = {
            entity: self.spark.read.parquet(str(batch_dir / f"{entity}.parquet"))
            for entity in ("clinicas", "profesionales", "servicios", "citas")
        }
        collector = RejectCollector(self.spark, "b_bad_reprog", base / "rejects")
        create_model(frames, manifest["window"], self.spark, rejects=collector)
        self.assertIn("citas:fk_reprogramacion", collector.summary()["por_regla"])

    # ------------------------------------------------------------------
    # 3. Traslado de partición, reprogramación inter-lote y versiones (E2-4, E2-8)
    # ------------------------------------------------------------------

    def test_traslado_de_mes_reconstruye_particion_origen_y_destino_sin_tocar_otra(self) -> None:
        base, control, warehouse = self._base("traslado_mes")
        state_path = write_state(base, extraction_seq=20)
        initialize_locks(control)

        init_dir, init_m, init_sha = write_batch(
            base,
            "tm_init",
            [
                cita(1, cambio_seq=1, dia=10, mes=1),
                cita(2, cambio_seq=2, dia=10, mes=2),
                cita(3, cambio_seq=3, dia=10, mes=3),
            ],
            mode="initial",
            lower=0,
            upper=10,
            total=3,
        )
        snap = prepare(self.spark, warehouse / "medicitas_e2_initial", init_dir, init_m, init_sha, rejects_dir=base / "rejects")
        info = journal_info("tm_init", init_m, init_sha)
        info.update(entries=[], expected=snap["citas"], applied_rows=snap["citas"])
        self._publish(warehouse, control, state_path, info)

        # Cita 1 se mueve de enero (2026-01) a febrero (2026-02). Marzo (2026-03) no cambia.
        inc_dir, inc_m, inc_sha = write_batch(
            base,
            "tm_move",
            [cita(1, cambio_seq=11, version=2, dia=15, mes=2, creada_utc=ts(1, month=1))],
            lower=10,
            upper=20,
            total=3,
        )
        staged = stage_incremental(self.spark, warehouse, inc_dir, inc_m, rejects_dir=base / "rejects")
        fact_months = sorted(e["month"] for e in staged["entries"] if e["table"] == "fact_cita")
        self.assertEqual(fact_months, ["2026-01", "2026-02"])

        inc_info = journal_info("tm_move", inc_m, inc_sha)
        inc_info.update(staged)
        self._publish(warehouse, control, state_path, inc_info)

        counts = {
            r["mes_atencion"]: r["count"]
            for r in self.spark.table("medicitas_olap.fact_cita").groupBy("mes_atencion").count().collect()
        }
        self.assertEqual(counts, {"2026-02": 2, "2026-03": 1})

    def test_reprogramacion_inter_lote_conserva_original_y_vinculo_sucesora(self) -> None:
        base, control, warehouse = self._base("reprog_inter")
        state_path = write_state(base, extraction_seq=20)
        initialize_locks(control)

        init_dir, init_m, init_sha = write_batch(
            base, "ri_init", [cita(1, cambio_seq=1, dia=5, mes=1)], mode="initial", lower=0, upper=10, total=1
        )
        snap = prepare(self.spark, warehouse / "medicitas_e2_initial", init_dir, init_m, init_sha, rejects_dir=base / "rejects")
        info = journal_info("ri_init", init_m, init_sha)
        info.update(entries=[], expected=snap["citas"], applied_rows=snap["citas"])
        self._publish(warehouse, control, state_path, info)

        inc_dir, inc_m, inc_sha = write_batch(
            base,
            "ri_inc",
            [
                cita(1, cambio_seq=11, version=2, estado="reprogramada", dia=5, mes=1),
                cita(
                    2,
                    cambio_seq=12,
                    version=1,
                    estado="reservada",
                    dia=20,
                    mes=1,
                    id_cita_origen=1,
                    creada_utc=ts(10, 10, month=1),
                ),
            ],
            lower=10,
            upper=20,
            total=2,
        )
        staged = stage_incremental(self.spark, warehouse, inc_dir, inc_m, rejects_dir=base / "rejects")
        inc_info = journal_info("ri_inc", inc_m, inc_sha)
        inc_info.update(staged)
        self._publish(warehouse, control, state_path, inc_info)

        rows = {
            r["id_cita"]: (r["estado"], r["id_cita_origen"], r["version"])
            for r in self.spark.table("medicitas_olap.fact_cita").collect()
        }
        self.assertEqual(rows, {1: ("reprogramada", None, 2), 2: ("reservada", 1, 1)})

    def test_multiples_versiones_desordenadas_en_lote_gana_la_mayor(self) -> None:
        base, control, warehouse = self._base("versiones_desordenadas")
        state_path = write_state(base, extraction_seq=20)
        initialize_locks(control)

        init_dir, init_m, init_sha = write_batch(
            base, "vd_init", [cita(1, cambio_seq=1, version=1, estado="reservada")], mode="initial", lower=0, upper=10, total=1
        )
        snap = prepare(self.spark, warehouse / "medicitas_e2_initial", init_dir, init_m, init_sha, rejects_dir=base / "rejects")
        info = journal_info("vd_init", init_m, init_sha)
        info.update(entries=[], expected=snap["citas"], applied_rows=snap["citas"])
        self._publish(warehouse, control, state_path, info)

        inc_dir, inc_m, inc_sha = write_batch(
            base,
            "vd_inc",
            [
                cita(1, cambio_seq=11, version=2, estado="cancelada"),
                cita(1, cambio_seq=12, version=4, estado="atendida"),
                cita(1, cambio_seq=13, version=3, estado="ausente"),
            ],
            lower=10,
            upper=20,
            total=1,
        )
        staged = stage_incremental(self.spark, warehouse, inc_dir, inc_m, rejects_dir=base / "rejects")
        inc_info = journal_info("vd_inc", inc_m, inc_sha)
        inc_info.update(staged)
        self._publish(warehouse, control, state_path, inc_info)

        row = self.spark.table("medicitas_olap.fact_cita").first()
        self.assertEqual(row["version"], 4)
        self.assertEqual(row["estado"], "atendida")

    def test_version_atrasada_en_lote_posterior_no_aplica_cambios(self) -> None:
        base, control, warehouse = self._base("atrasada_posterior")
        state_path = write_state(base, extraction_seq=30)
        initialize_locks(control)

        init_dir, init_m, init_sha = write_batch(
            base, "ap_init", [cita(1, cambio_seq=1, version=2, estado="atendida")], mode="initial", lower=0, upper=10, total=1
        )
        snap = prepare(self.spark, warehouse / "medicitas_e2_initial", init_dir, init_m, init_sha, rejects_dir=base / "rejects")
        info = journal_info("ap_init", init_m, init_sha)
        info.update(entries=[], expected=snap["citas"], applied_rows=snap["citas"])
        self._publish(warehouse, control, state_path, info)

        inc_dir, inc_m, inc_sha = write_batch(
            base,
            "ap_old",
            [cita(1, cambio_seq=11, version=1, estado="reservada")],
            lower=10,
            upper=20,
            total=1,
        )
        staged = stage_incremental(self.spark, warehouse, inc_dir, inc_m, rejects_dir=base / "rejects")
        self.assertEqual(staged["applied_rows"], 0)
        self.assertEqual([e for e in staged["entries"] if e["table"] == "fact_cita"], [])


if __name__ == "__main__":
    unittest.main()
