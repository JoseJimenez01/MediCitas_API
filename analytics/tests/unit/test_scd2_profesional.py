"""Pruebas unitarias del módulo SCD tipo 2 en ``dim_profesional`` (R7).

Se ejecuta en la imagen de Airflow:
    docker compose exec -T airflow python -m unittest discover \
        -s /opt/medicitas/tests/unit -p 'test_scd2_profesional.py' -v
"""

from __future__ import annotations

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from load.publication import initialize_locks, write_json
from load.publish import finish
from transform.generation import prepare, stage_incremental
from transform.model import SCD2_BEGIN_OF_TIME, SCD2_END_OF_TIME, validate_scd2_profesional
from validate.window import journal_info

from olap_fixtures import cita, ts, write_batch, write_state

DIM_PROF_SCHEMA = StructType(
    [
        StructField("profesional_sk", StringType(), False),
        StructField("id_clinica", IntegerType(), False),
        StructField("id_profesional", IntegerType(), False),
        StructField("profesional", StringType(), False),
        StructField("id_especialidad", IntegerType(), False),
        StructField("especialidad", StringType(), False),
        StructField("activo", BooleanType(), False),
        StructField("actualizado_utc", TimestampType(), False),
        StructField("version_dim", IntegerType(), False),
        StructField("vigente_desde", TimestampType(), False),
        StructField("vigente_hasta", TimestampType(), False),
        StructField("es_actual", BooleanType(), False),
    ]
)


def _prof(
    id_profesional: int = 1,
    *,
    nombre: str = "Dra. Uno",
    id_especialidad: int = 1,
    especialidad: str = "General",
    activo: bool = True,
    actualizado: datetime | None = None,
) -> dict:
    return {
        "id_clinica": 1,
        "id_profesional": id_profesional,
        "nombre_profesional": nombre,
        "id_especialidad": id_especialidad,
        "especialidad": especialidad,
        "activo": activo,
        "actualizado_en_utc": actualizado or ts(1),
    }


def _naive_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=None)


class Scd2ProfesionalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-scd2-tests")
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

    def _load_initial(
        self,
        base: Path,
        warehouse: Path,
        control: Path,
        state_path: Path,
        batch_id: str,
        citas: list[dict],
        profesionales: list[dict],
        *,
        upper: int = 10,
    ) -> None:
        directory, manifest, checksum = write_batch(
            base,
            batch_id,
            citas,
            mode="initial",
            lower=0,
            upper=upper,
            total=len(citas),
            profesionales=profesionales,
        )
        snapshot = prepare(
            self.spark,
            warehouse / "medicitas_e2_initial",
            directory,
            manifest,
            checksum,
            rejects_dir=base / "rejects",
        )
        info = journal_info(batch_id, manifest, checksum)
        info.update(entries=[], expected=snapshot["citas"], applied_rows=snapshot["citas"])
        self._publish(warehouse, control, state_path, info)

    def _load_incremental(
        self,
        base: Path,
        warehouse: Path,
        control: Path,
        state_path: Path,
        batch_id: str,
        citas: list[dict],
        profesionales: list[dict],
        *,
        lower: int,
        upper: int,
        total: int,
    ) -> dict:
        directory, manifest, checksum = write_batch(
            base,
            batch_id,
            citas,
            mode="incremental",
            lower=lower,
            upper=upper,
            total=total,
            profesionales=profesionales,
        )
        staged = stage_incremental(
            self.spark, warehouse, directory, manifest, rejects_dir=base / "rejects"
        )
        info = journal_info(batch_id, manifest, checksum)
        info.update(staged)
        self._publish(warehouse, control, state_path, info)
        return staged

    def test_cambio_especialidad_asocia_citas_antes_y_despues_y_es_idempotente(self) -> None:
        base, control, warehouse = self._base("scd2_cambio_y_idempotencia")
        state_path = write_state(base, extraction_seq=50)
        initialize_locks(control)

        # Lote 1 (inicial): Dra. Uno en General; Cita 1 creada el día 5.
        self._load_initial(
            base,
            warehouse,
            control,
            state_path,
            "b1_init",
            [cita(1, cambio_seq=1, dia=6, creada_utc=ts(5, 9))],
            [_prof(1, id_especialidad=1, especialidad="General", actualizado=ts(1))],
            upper=10,
        )

        # Lote 2 (incremental): Dra. Uno cambia a Cardiología el día 10 a las 12:00 UTC.
        # Cita 2 se creó antes del cambio (día 10 08:00) y Cita 3 después (día 10 15:00).
        cambio_ts = ts(10, 12)
        self._load_incremental(
            base,
            warehouse,
            control,
            state_path,
            "b2_cambio",
            [
                cita(2, cambio_seq=11, dia=11, creada_utc=ts(10, 8)),
                cita(3, cambio_seq=12, dia=12, creada_utc=ts(10, 15)),
            ],
            [_prof(1, id_especialidad=2, especialidad="Cardiología", actualizado=cambio_ts)],
            lower=10,
            upper=20,
            total=3,
        )

        dim = (
            self.spark.table("medicitas_olap.dim_profesional")
            .orderBy("version_dim")
            .collect()
        )
        self.assertEqual(len(dim), 2)
        v1, v2 = dim
        self.assertEqual(v1["profesional_sk"], "P:1:1:v1")
        self.assertEqual(v1["especialidad"], "General")
        self.assertFalse(v1["es_actual"])
        self.assertEqual(v1["vigente_hasta"], _naive_utc(cambio_ts))

        self.assertEqual(v2["profesional_sk"], "P:1:1:v2")
        self.assertEqual(v2["especialidad"], "Cardiología")
        self.assertTrue(v2["es_actual"])
        self.assertEqual(v2["vigente_desde"], _naive_utc(cambio_ts))
        self.assertEqual(
            v2["vigente_hasta"],
            datetime.strptime(SCD2_END_OF_TIME, "%Y-%m-%d %H:%M:%S"),
        )
        self.assertEqual(v1["vigente_hasta"], v2["vigente_desde"])

        vista = {
            row["id_cita"]: row["especialidad"]
            for row in self.spark.table("medicitas_olap.v_citas").collect()
        }
        self.assertEqual(vista, {1: "General", 2: "General", 3: "Cardiología"})

        # Lote 3: repetir exactamente la misma especialidad (incluso con timestamp posterior)
        # NO debe crear v3 ni modificar las claves sustitutas existentes.
        self._load_incremental(
            base,
            warehouse,
            control,
            state_path,
            "b3_repeticion",
            [cita(4, cambio_seq=21, dia=15, creada_utc=ts(12, 9))],
            [_prof(1, id_especialidad=2, especialidad="Cardiología", actualizado=ts(12, 0))],
            lower=20,
            upper=30,
            total=4,
        )
        dim_after_repeat = (
            self.spark.table("medicitas_olap.dim_profesional")
            .orderBy("version_dim")
            .collect()
        )
        self.assertEqual(len(dim_after_repeat), 2)
        self.assertEqual(
            [row["profesional_sk"] for row in dim_after_repeat],
            ["P:1:1:v1", "P:1:1:v2"],
        )
        self.assertEqual(dim_after_repeat[1]["vigente_desde"], _naive_utc(cambio_ts))

        # Lote 4: actualizar el estado de citas previas al cambio (v1) después del cambio
        # NO debe moverlas a v2.
        self._load_incremental(
            base,
            warehouse,
            control,
            state_path,
            "b4_cambio_estado",
            [
                cita(
                    1,
                    cambio_seq=31,
                    version=2,
                    estado="atendida",
                    dia=6,
                    creada_utc=ts(5, 9),
                    actualizada_en_utc=ts(13, 10),
                ),
                cita(
                    2,
                    cambio_seq=32,
                    version=2,
                    estado="cancelada",
                    dia=11,
                    creada_utc=ts(10, 8),
                    actualizada_en_utc=ts(13, 11),
                ),
            ],
            [_prof(1, id_especialidad=2, especialidad="Cardiología", actualizado=cambio_ts)],
            lower=30,
            upper=40,
            total=4,
        )

        facts = {
            row["id_cita"]: (row["profesional_sk"], row["estado"], row["version"])
            for row in self.spark.table("medicitas_olap.fact_cita").collect()
        }
        self.assertEqual(
            facts,
            {
                1: ("P:1:1:v1", "atendida", 2),
                2: ("P:1:1:v1", "cancelada", 2),
                3: ("P:1:1:v2", "reservada", 1),
                4: ("P:1:1:v2", "reservada", 1),
            },
        )
        vista_final = {
            row["id_cita"]: (row["especialidad"], row["estado"])
            for row in self.spark.table("medicitas_olap.v_citas").collect()
        }
        self.assertEqual(
            vista_final,
            {
                1: ("General", "atendida"),
                2: ("General", "cancelada"),
                3: ("Cardiología", "reservada"),
                4: ("Cardiología", "reservada"),
            },
        )

    def test_reconstruccion_multiples_cambios_y_retorno_a_especialidad_previa(self) -> None:
        base, control, warehouse = self._base("scd2_multiples_versiones")
        state_path = write_state(base, extraction_seq=40)
        initialize_locks(control)

        self._load_initial(
            base,
            warehouse,
            control,
            state_path,
            "m1_init",
            [cita(1, cambio_seq=1, dia=5, creada_utc=ts(2, 10))],
            [_prof(1, id_especialidad=1, especialidad="General", actualizado=ts(1))],
            upper=10,
        )
        # Cambio 1: General → Cardiología (sin citas nuevas en este lote)
        staged_empty = self._load_incremental(
            base,
            warehouse,
            control,
            state_path,
            "m2_solo_dim",
            [],
            [_prof(1, id_especialidad=2, especialidad="Cardiología", actualizado=ts(10, 0))],
            lower=10,
            upper=20,
            total=1,
        )
        self.assertEqual(staged_empty["applied_rows"], 0)
        self.assertEqual(
            [e for e in staged_empty["entries"] if e["table"] == "fact_cita"], []
        )

        # Cambio 2: Cardiología → General (retorno A → B → A) + alta de profesional 2
        self._load_incremental(
            base,
            warehouse,
            control,
            state_path,
            "m3_retorno_y_nuevo_prof",
            [
                cita(2, cambio_seq=21, dia=15, creada_utc=ts(12, 10), id_profesional=1),
                cita(3, cambio_seq=22, dia=22, creada_utc=ts(21, 10), id_profesional=1),
                cita(4, cambio_seq=23, dia=22, creada_utc=ts(21, 11), id_profesional=2),
            ],
            [
                _prof(1, id_especialidad=1, especialidad="General", actualizado=ts(20, 0)),
                _prof(
                    2,
                    nombre="Dr. Dos",
                    id_especialidad=3,
                    especialidad="Pediatría",
                    actualizado=ts(19, 0),
                ),
            ],
            lower=20,
            upper=30,
            total=4,
        )

        prof1_versions = (
            self.spark.table("medicitas_olap.dim_profesional")
            .where("id_profesional = 1")
            .orderBy("version_dim")
            .collect()
        )
        self.assertEqual(len(prof1_versions), 3)
        self.assertEqual(
            [(r["profesional_sk"], r["especialidad"], r["es_actual"]) for r in prof1_versions],
            [
                ("P:1:1:v1", "General", False),
                ("P:1:1:v2", "Cardiología", False),
                ("P:1:1:v3", "General", True),
            ],
        )
        self.assertEqual(prof1_versions[0]["vigente_hasta"], prof1_versions[1]["vigente_desde"])
        self.assertEqual(prof1_versions[1]["vigente_hasta"], prof1_versions[2]["vigente_desde"])

        facts = {
            row["id_cita"]: row["profesional_sk"]
            for row in self.spark.table("medicitas_olap.fact_cita").collect()
        }
        self.assertEqual(
            facts,
            {
                1: "P:1:1:v1",
                2: "P:1:1:v2",
                3: "P:1:1:v3",
                4: "P:1:2:v1",
            },
        )

    def test_validate_scd2_rechaza_solapes_y_multiples_actuales(self) -> None:
        begin = datetime.strptime(SCD2_BEGIN_OF_TIME, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc
        )
        end = datetime.strptime(SCD2_END_OF_TIME, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc
        )

        # Intervalos solapados: v1 termina el día 12, v2 empieza el día 10.
        overlapping = self.spark.createDataFrame(
            [
                ("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, begin, ts(12), False),
                ("P:1:1:v2", 1, 1, "Dra. Uno", 2, "Cardio", True, ts(10), 2, ts(10), end, True),
            ],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(overlapping)

        # Dos versiones marcadas como actuales simultáneamente.
        two_active = self.spark.createDataFrame(
            [
                ("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, begin, end, True),
                ("P:1:1:v2", 1, 1, "Dra. Uno", 2, "Cardio", True, ts(10), 2, ts(10), end, True),
            ],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(two_active)

        # Intervalo vacío (vigente_desde == vigente_hasta).
        zero_width = self.spark.createDataFrame(
            [
                ("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, ts(10), ts(10), False),
                ("P:1:1:v2", 1, 1, "Dra. Uno", 2, "Cardio", True, ts(10), 2, ts(10), end, True),
            ],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(zero_width)

    def test_validate_scd2_rechaza_cero_actuales_version_cero_y_sk_duplicado(self) -> None:
        begin = datetime.strptime(SCD2_BEGIN_OF_TIME, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc
        )
        end = datetime.strptime(SCD2_END_OF_TIME, "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc
        )

        # Cero versiones actuales.
        no_active = self.spark.createDataFrame(
            [("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, begin, ts(10), False)],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(no_active)

        # version_dim < 1.
        bad_ver = self.spark.createDataFrame(
            [("P:1:1:v0", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 0, begin, end, True)],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(bad_ver)

        # Fila cerrada con vigente_hasta igual al centinela de fin abierto.
        closed_with_end = self.spark.createDataFrame(
            [
                ("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, begin, end, False),
                ("P:1:1:v2", 1, 1, "Dra. Uno", 2, "Cardio", True, ts(10), 2, ts(10), end, True),
            ],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(closed_with_end)

        # profesional_sk duplicado.
        dup_sk = self.spark.createDataFrame(
            [
                ("P:1:1:v1", 1, 1, "Dra. Uno", 1, "General", True, ts(1), 1, begin, ts(10), False),
                ("P:1:1:v1", 1, 1, "Dra. Uno", 2, "Cardio", True, ts(10), 2, ts(10), end, True),
            ],
            DIM_PROF_SCHEMA,
        )
        with self.assertRaises(ValueError):
            validate_scd2_profesional(dup_sk)

    def test_frontera_exacta_intervalo_semiabierto_asocia_v2_y_un_segundo_antes_v1(self) -> None:
        base, control, warehouse = self._base("scd2_frontera_exacta")
        state_path = write_state(base, extraction_seq=30)
        initialize_locks(control)

        self._load_initial(
            base, warehouse, control, state_path, "fe_init",
            [cita(1, cambio_seq=1, dia=5, creada_utc=ts(2, 10))],
            [_prof(1, id_especialidad=1, especialidad="General", actualizado=ts(1))],
            upper=10,
        )
        cambio_ts = datetime(2026, 1, 10, 12, 0, 0, tzinfo=timezone.utc)
        antes_1s = datetime(2026, 1, 10, 11, 59, 59, tzinfo=timezone.utc)
        self._load_incremental(
            base, warehouse, control, state_path, "fe_inc",
            [
                cita(2, cambio_seq=11, dia=12, creada_utc=antes_1s),
                cita(3, cambio_seq=12, dia=12, creada_utc=cambio_ts),
            ],
            [_prof(1, id_especialidad=2, especialidad="Cardiologia", actualizado=cambio_ts)],
            lower=10, upper=20, total=3,
        )
        by_cita = {
            r["id_cita"]: r["profesional_sk"]
            for r in self.spark.table("medicitas_olap.fact_cita").collect()
        }
        self.assertEqual(by_cita, {1: "P:1:1:v1", 2: "P:1:1:v1", 3: "P:1:1:v2"})

    def test_cambio_nombre_y_desactivacion_crean_versiones_scd2(self) -> None:
        base, control, warehouse = self._base("scd2_nombre_y_activo")
        state_path = write_state(base, extraction_seq=40)
        initialize_locks(control)

        self._load_initial(
            base, warehouse, control, state_path, "na_init",
            [cita(1, cambio_seq=1, dia=5, creada_utc=ts(2, 10))],
            [_prof(1, nombre="Dra. Uno", activo=True, actualizado=ts(1))],
            upper=10,
        )
        self._load_incremental(
            base, warehouse, control, state_path, "na_nombre",
            [cita(2, cambio_seq=11, dia=12, creada_utc=ts(11, 10))],
            [_prof(1, nombre="Dra. Uno Casada", activo=True, actualizado=ts(10, 0))],
            lower=10, upper=20, total=2,
        )
        self._load_incremental(
            base, warehouse, control, state_path, "na_inactivo",
            [],
            [_prof(1, nombre="Dra. Uno Casada", activo=False, actualizado=ts(15, 0))],
            lower=20, upper=30, total=2,
        )
        versions = (
            self.spark.table("medicitas_olap.dim_profesional")
            .orderBy("version_dim")
            .collect()
        )
        self.assertEqual(
            [(r["profesional_sk"], r["profesional"], r["activo"], r["es_actual"]) for r in versions],
            [
                ("P:1:1:v1", "Dra. Uno", True, False),
                ("P:1:1:v2", "Dra. Uno Casada", True, False),
                ("P:1:1:v3", "Dra. Uno Casada", False, True),
            ],
        )

    def test_cambio_con_clock_skew_evita_solape_con_ajuste_de_microsegundo(self) -> None:
        base, control, warehouse = self._base("scd2_clock_skew")
        state_path = write_state(base, extraction_seq=40)
        initialize_locks(control)

        self._load_initial(
            base, warehouse, control, state_path, "cs_init",
            [cita(1, cambio_seq=1, dia=5, creada_utc=ts(2, 10))],
            [_prof(1, id_especialidad=1, especialidad="General", actualizado=ts(10, 0))],
            upper=10,
        )
        self._load_incremental(
            base, warehouse, control, state_path, "cs_c1",
            [],
            [_prof(1, id_especialidad=2, especialidad="Cardiologia", actualizado=ts(10, 0))],
            lower=10, upper=20, total=1,
        )
        # Segundo cambio reportando timestamp <= vigente_desde de v2 (skew de reloj)
        self._load_incremental(
            base, warehouse, control, state_path, "cs_c2_skew",
            [],
            [_prof(1, id_especialidad=3, especialidad="Pediatria", actualizado=ts(9, 0))],
            lower=20, upper=30, total=1,
        )
        versions = (
            self.spark.table("medicitas_olap.dim_profesional")
            .orderBy("version_dim")
            .collect()
        )
        self.assertEqual(len(versions), 3)
        self.assertLess(versions[1]["vigente_desde"], versions[1]["vigente_hasta"])
        self.assertEqual(versions[1]["vigente_hasta"], versions[2]["vigente_desde"])
        self.assertTrue(versions[2]["es_actual"])

    def test_profesional_ausente_en_lote_entrante_conserva_version_previa(self) -> None:
        base, control, warehouse = self._base("scd2_prof_ausente")
        state_path = write_state(base, extraction_seq=30)
        initialize_locks(control)

        self._load_initial(
            base, warehouse, control, state_path, "pa_init",
            [
                cita(1, cambio_seq=1, dia=5, id_profesional=1, creada_utc=ts(2, 10)),
                cita(2, cambio_seq=2, dia=5, id_profesional=2, creada_utc=ts(2, 11)),
            ],
            [
                _prof(1, nombre="Dra. Uno", actualizado=ts(1)),
                _prof(2, nombre="Dr. Dos", id_especialidad=2, especialidad="Pediatria", actualizado=ts(1)),
            ],
            upper=10,
        )
        # Lote incremental donde solo aparece el profesional 1; el 2 debe seguir intacto.
        self._load_incremental(
            base, warehouse, control, state_path, "pa_inc",
            [],
            [_prof(1, nombre="Dra. Uno", id_especialidad=3, especialidad="Cardiologia", actualizado=ts(10, 0))],
            lower=10, upper=20, total=2,
        )
        dim = self.spark.table("medicitas_olap.dim_profesional")
        prof2 = dim.where("id_profesional = 2").collect()
        self.assertEqual(len(prof2), 1)
        self.assertEqual(prof2[0]["profesional_sk"], "P:1:2:v1")
        self.assertTrue(prof2[0]["es_actual"])
        self.assertEqual(self.spark.table("medicitas_olap.v_citas").count(), 2)


if __name__ == "__main__":
    unittest.main()
