"""Prueba sintética de la generación Parquet y regresión de la delegación del CLI.

Se ejecuta en la imagen de Airflow:
    docker compose run --rm --no-deps --entrypoint python airflow \
        -m unittest discover -s /opt/medicitas/tests/unit -p 'test_generation.py'
"""

from __future__ import annotations

import hashlib
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

import load.publish as publish
from config import SCHEMA_VERSION
from transform import generation

BATCH = "batch_20260101T000000Z_initial_abc12345"
ZONA = "America/Costa_Rica"
SCHEMAS = {
    "clinicas": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("nombre", pa.string()),
            pa.field("identificador", pa.string()),
            pa.field("zona_horaria", pa.string()),
        ]
    ),
    "profesionales": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_profesional", pa.int32()),
            pa.field("nombre_profesional", pa.string()),
            pa.field("id_especialidad", pa.int32()),
            pa.field("especialidad", pa.string()),
            pa.field("activo", pa.bool_()),
            pa.field("actualizado_en_utc", pa.timestamp("us", tz="UTC")),
        ]
    ),
    "servicios": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_servicio", pa.int32()),
            pa.field("id_especialidad", pa.int32()),
            pa.field("especialidad", pa.string()),
            pa.field("nombre", pa.string()),
            pa.field("duracion_min", pa.int32()),
        ]
    ),
    "citas": pa.schema(
        [
            pa.field("id_clinica", pa.int32()),
            pa.field("id_cita", pa.int32()),
            pa.field("id_cita_origen", pa.int32()),
            pa.field("id_profesional", pa.int32()),
            pa.field("id_servicio", pa.int32()),
            pa.field("creada_utc", pa.timestamp("us", tz="UTC")),
            pa.field("hora_inicio_utc", pa.timestamp("us", tz="UTC")),
            pa.field("hora_fin_utc", pa.timestamp("us", tz="UTC")),
            pa.field("estado", pa.string()),
            pa.field("motivo_cancelada", pa.string()),
            pa.field("version", pa.int32()),
            pa.field("actualizada_en_utc", pa.timestamp("us", tz="UTC")),
            pa.field("cambio_seq", pa.int64()),
        ]
    ),
}


def _ts(hour: int) -> datetime:
    return datetime(2026, 1, 5, hour, 0, tzinfo=timezone.utc)


def _cita(idx: int, estado: str) -> dict:
    return {
        "id_clinica": 1,
        "id_cita": idx,
        "id_cita_origen": None,
        "id_profesional": 1,
        "id_servicio": 1,
        "creada_utc": _ts(0),
        "hora_inicio_utc": _ts(10),
        "hora_fin_utc": datetime(2026, 1, 5, 10, 30, tzinfo=timezone.utc),
        "estado": estado,
        "motivo_cancelada": None,
        "version": 1,
        "actualizada_en_utc": _ts(1),
        "cambio_seq": idx,
    }


def _write_batch(base: Path, batch_id: str = BATCH) -> tuple[Path, dict, str]:
    directory = base / "raw" / batch_id
    directory.mkdir(parents=True, exist_ok=True)
    rows = {
        "clinicas": [{"id_clinica": 1, "nombre": "Central", "identificador": "CEN-1", "zona_horaria": ZONA}],
        "profesionales": [
            {
                "id_clinica": 1,
                "id_profesional": 1,
                "nombre_profesional": "Dra. Uno",
                "id_especialidad": 1,
                "especialidad": "General",
                "activo": True,
                "actualizado_en_utc": _ts(0),
            }
        ],
        "servicios": [
            {"id_clinica": 1, "id_servicio": 1, "id_especialidad": 1, "especialidad": "General", "nombre": "Consulta", "duracion_min": 30}
        ],
        "citas": [_cita(1, "reservada"), _cita(2, "estado_no_existe")],
    }
    files = {}
    schemas = {}
    for entity, schema in SCHEMAS.items():
        table = pa.Table.from_pylist(rows[entity], schema=schema)
        path = directory / f"{entity}.parquet"
        pq.write_table(table, path)
        files[entity] = {
            "filename": path.name,
            "rows": table.num_rows,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        }
        schemas[entity] = [
            {"name": field.name, "type": str(field.type), "nullable": field.nullable}
            for field in schema
        ]
    manifest = {
        "batch_id": batch_id,
        "mode": "initial",
        "status": "COMPLETE",
        "schema_version": SCHEMA_VERSION,
        "window": {"from_cambio_seq": 0, "to_cambio_seq": 10, "cutoff_ts_utc": "2026-01-05T00:00:00+00:00"},
        "total_citas_in_oltp_at_cutoff": 2,
        "row_counts": {entity: len(rows[entity]) for entity in rows},
        "files": files,
        "schemas": schemas,
    }
    manifest_path = directory / "_MANIFEST.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return directory, manifest, hashlib.sha256(manifest_path.read_bytes()).hexdigest()


class GenerationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medicitas-generation-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_cli_delega_en_generacion(self) -> None:
        self.assertIs(publish.prepare, generation.prepare)
        self.assertIs(publish.stage_incremental, generation.stage_incremental)

    def test_prepare_genera_snapshot_y_cuarentena(self) -> None:
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            directory, manifest, checksum = _write_batch(base)
            target = base / "warehouse" / "medicitas_e2_initial"
            rejects_dir = base / "rejects"

            info = generation.prepare(
                self.spark, target, directory, manifest, checksum, rejects_dir=rejects_dir
            )

            self.assertEqual(info["citas"], 1)
            metrics = info["metrics"]
            self.assertEqual(metrics["leidos"]["citas"], 2)
            self.assertEqual(metrics["validos"]["citas"], 1)
            self.assertEqual(metrics["rechazados"]["total"], 1)
            self.assertEqual(metrics["aplicados"], 1)
            self.assertTrue((target / "_SNAPSHOT.json").is_file())
            self.assertTrue((target / "fact_cita").is_dir())
            stored = self.spark.read.parquet(str(target / "fact_cita"))
            self.assertEqual(stored.count(), 1)
            quarantined = self.spark.read.parquet(str(rejects_dir / BATCH))
            self.assertEqual(quarantined.count(), 1)
            self.assertEqual(quarantined.first()["regla"], "cita_invalida")

    def test_prepare_idempotente_con_el_mismo_lote(self) -> None:
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            directory, manifest, checksum = _write_batch(base)
            target = base / "warehouse" / "medicitas_e2_initial"
            first = generation.prepare(
                self.spark, target, directory, manifest, checksum, rejects_dir=base / "rejects"
            )
            second = generation.prepare(
                self.spark, target, directory, manifest, checksum, rejects_dir=base / "rejects"
            )
            self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
