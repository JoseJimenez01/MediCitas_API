"""Pruebas unitarias exhaustivas de contratos Arrow, estado, locks y validación (E2-1..E2-3, E2-8, E2-10).

Se ejecuta en ``olap-extractor``:
    docker compose --profile olap run --rm --entrypoint pytest olap-extractor \
        -v /app/tests/unit/test_extract_contracts_and_state.py
"""

from __future__ import annotations

import fcntl
import json
import stat
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from extract.schemas import (
    CITAS_SCHEMA,
    CLINICAS_SCHEMA,
    ENTITY_SCHEMAS,
    ENTITY_SPECS,
    FORBIDDEN_PII_COLUMNS,
    PROFESIONALES_SCHEMA,
    SERVICIOS_SCHEMA,
    assert_no_pii_columns,
)
from extract.state import (
    BatchManifestError,
    MANIFEST_FILENAME,
    append_jsonl,
    atomic_write_json,
    list_pending_warehouse_batches,
    list_ready_batches,
    load_state,
    mark_batch_applied,
    save_state,
    sha256_file,
    validate_batch_directory,
)
from load.publication import initialize_locks, lock, read_json, write_json

from olap_fixtures import cita, write_batch


# ---------------------------------------------------------------------------
# 1. Contratos Arrow y privacidad sin PII (E2-1, E2-10)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("entity", ["citas", "clinicas", "servicios", "profesionales"])
def test_esquema_entidad_sin_columnas_pii(entity: str) -> None:
    spec = ENTITY_SCHEMAS[entity]
    assert_no_pii_columns(spec.arrow_schema)
    col_names = set(spec.columns())
    assert col_names.isdisjoint(FORBIDDEN_PII_COLUMNS)
    assert "nombre_paciente" not in col_names
    assert "password" not in col_names


@pytest.mark.parametrize("pii_col", sorted(FORBIDDEN_PII_COLUMNS))
def test_assert_no_pii_rechaza_cada_columna_prohibida(pii_col: str) -> None:
    bad_schema = pa.schema([pa.field("id_clinica", pa.int32()), pa.field(pii_col, pa.string())])
    with pytest.raises(ValueError, match=pii_col):
        assert_no_pii_columns(bad_schema)


def test_especificaciones_entidades_son_cuatro_y_unicas() -> None:
    names = [s.name for s in ENTITY_SPECS]
    views = [s.view_name for s in ENTITY_SPECS]
    assert names == ["citas", "clinicas", "servicios", "profesionales"]
    assert all(v.startswith("v_olap_") for v in views)
    assert len(set(views)) == 4
    assert ENTITY_SCHEMAS["citas"].incremental is True
    assert all(not ENTITY_SCHEMAS[e].incremental for e in ("clinicas", "servicios", "profesionales"))


def test_citas_schema_tipos_y_nulabilidad_exactos() -> None:
    by_name = {f.name: f for f in CITAS_SCHEMA}
    assert by_name["id_clinica"].type == pa.int32() and not by_name["id_clinica"].nullable
    assert by_name["id_cita"].type == pa.int32() and not by_name["id_cita"].nullable
    assert by_name["id_cita_origen"].nullable is True
    assert by_name["motivo_cancelada"].nullable is True
    assert by_name["cambio_seq"].type == pa.int64() and not by_name["cambio_seq"].nullable
    assert by_name["version"].type == pa.int32() and not by_name["version"].nullable
    for ts_col in ("creada_utc", "hora_inicio_utc", "hora_fin_utc", "actualizada_en_utc"):
        assert by_name[ts_col].type == pa.timestamp("us", tz="UTC")
        assert not by_name[ts_col].nullable


def test_dimensiones_schemas_tienen_claves_no_nulas() -> None:
    for schema, keys in (
        (CLINICAS_SCHEMA, ("id_clinica", "zona_horaria")),
        (SERVICIOS_SCHEMA, ("id_clinica", "id_servicio", "duracion_min")),
        (PROFESIONALES_SCHEMA, ("id_clinica", "id_profesional", "especialidad", "actualizado_en_utc")),
    ):
        fields = {f.name: f for f in schema}
        for key in keys:
            assert key in fields and not fields[key].nullable


def test_to_manifest_schema_serializa_metadatos_completos() -> None:
    for spec in ENTITY_SPECS:
        exported = spec.to_manifest_schema()
        assert len(exported) == len(spec.arrow_schema)
        for item, field in zip(exported, spec.arrow_schema):
            assert item == {"name": field.name, "type": str(field.type), "nullable": field.nullable}


# ---------------------------------------------------------------------------
# 2. Máquina de estado, escritura atómica y validación de lotes crudos (E2-3, CA4)
# ---------------------------------------------------------------------------


def test_load_state_crea_plantilla_por_defecto_si_no_existe(tmp_path: Path) -> None:
    state = load_state(tmp_path)
    assert state["schema_version"] == "1.0.0"
    assert state["extraction"]["last_cambio_seq"] == 0
    assert state["warehouse"]["last_applied_cambio_seq"] == 0
    assert state["warehouse"]["applied_batches"] == []
    assert state["warehouse"]["pending_batches"] == []


def test_save_state_es_atomico_y_no_deja_temporales(tmp_path: Path) -> None:
    state = load_state(tmp_path)
    state["extraction"]["last_cambio_seq"] = 42
    save_state(tmp_path, state)
    reloaded = load_state(tmp_path)
    assert reloaded["extraction"]["last_cambio_seq"] == 42
    tmp_files = list((tmp_path / "state").glob("*.tmp"))
    assert tmp_files == []


def test_append_jsonl_acumula_registros_validos(tmp_path: Path) -> None:
    log_path = tmp_path / "state" / "extraction_log.jsonl"
    append_jsonl(log_path, {"batch_id": "b1", "rows": 10})
    append_jsonl(log_path, {"batch_id": "b2", "rows": 5})
    lines = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    assert lines == [{"batch_id": "b1", "rows": 10}, {"batch_id": "b2", "rows": 5}]


def test_validate_batch_directory_acepta_lote_valido(tmp_path: Path) -> None:
    batch_dir, expected_manifest, _ = write_batch(
        tmp_path, "batch_ok", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    validated = validate_batch_directory(batch_dir)
    assert validated["batch_id"] == expected_manifest["batch_id"]
    assert validated["status"] == "COMPLETE"


def test_validate_batch_directory_rechaza_directorio_inexistente(tmp_path: Path) -> None:
    with pytest.raises(BatchManifestError, match="inexistente"):
        validate_batch_directory(tmp_path / "raw" / "no_existe")


def test_validate_batch_directory_rechaza_directorio_temporal(tmp_path: Path) -> None:
    temp_dir = tmp_path / "raw" / ".tmp_batch_interrumpido"
    temp_dir.mkdir(parents=True)
    with pytest.raises(BatchManifestError, match="temporal"):
        validate_batch_directory(temp_dir)


def test_validate_batch_directory_rechaza_sin_manifiesto(tmp_path: Path) -> None:
    batch_dir, _, _ = write_batch(
        tmp_path, "sin_manifest", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    (batch_dir / MANIFEST_FILENAME).unlink()
    with pytest.raises(BatchManifestError, match="Falta _MANIFEST.json"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_manifiesto_json_corrupto(tmp_path: Path) -> None:
    batch_dir, _, _ = write_batch(
        tmp_path, "json_roto", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    (batch_dir / MANIFEST_FILENAME).write_text("{json_invalido", encoding="utf-8")
    with pytest.raises(BatchManifestError, match="corrupto"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_lote_in_progress(tmp_path: Path) -> None:
    batch_dir, manifest, _ = write_batch(
        tmp_path, "in_progress", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    manifest["status"] = "IN_PROGRESS"
    atomic_write_json(batch_dir / MANIFEST_FILENAME, manifest)
    with pytest.raises(BatchManifestError, match="no esta finalizado"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_entidad_faltante_en_manifiesto(tmp_path: Path) -> None:
    batch_dir, manifest, _ = write_batch(
        tmp_path, "sin_entidad", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    del manifest["files"]["servicios"]
    atomic_write_json(batch_dir / MANIFEST_FILENAME, manifest)
    with pytest.raises(BatchManifestError, match="servicios"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_archivo_parquet_faltante(tmp_path: Path) -> None:
    batch_dir, _, _ = write_batch(
        tmp_path, "sin_parquet", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    (batch_dir / "citas.parquet").unlink()
    with pytest.raises(BatchManifestError, match="Archivo faltante"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_checksum_alterado(tmp_path: Path) -> None:
    batch_dir, manifest, _ = write_batch(
        tmp_path, "hash_malo", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    manifest["files"]["citas"]["sha256"] = "0" * 64
    atomic_write_json(batch_dir / MANIFEST_FILENAME, manifest)
    with pytest.raises(BatchManifestError, match="SHA-256"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_conteo_inconsistente(tmp_path: Path) -> None:
    batch_dir, manifest, _ = write_batch(
        tmp_path, "conteo_malo", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    manifest["files"]["citas"]["rows"] = 99
    atomic_write_json(batch_dir / MANIFEST_FILENAME, manifest)
    with pytest.raises(BatchManifestError, match="Conteo inconsistente"):
        validate_batch_directory(batch_dir)


def test_validate_batch_directory_rechaza_esquema_alterado(tmp_path: Path) -> None:
    batch_dir, manifest, _ = write_batch(
        tmp_path, "esquema_malo", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1
    )
    bad_table = pa.Table.from_pylist([{"id_clinica": 1, "extra": "x"}])
    bad_path = batch_dir / "clinicas.parquet"
    pq.write_table(bad_table, bad_path)
    manifest["files"]["clinicas"]["sha256"] = sha256_file(bad_path)
    manifest["files"]["clinicas"]["rows"] = 1
    atomic_write_json(batch_dir / MANIFEST_FILENAME, manifest)
    with pytest.raises(BatchManifestError, match="Esquema inconsistente"):
        validate_batch_directory(batch_dir)


def test_list_ready_y_pending_ignoran_temporales_y_ya_aplicados(tmp_path: Path) -> None:
    write_batch(tmp_path, "batch_01", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=5, total=1)
    write_batch(tmp_path, "batch_02", [cita(2, cambio_seq=6)], mode="incremental", lower=5, upper=10, total=2)
    (tmp_path / "raw" / ".tmp_interrumpido").mkdir(parents=True)
    (tmp_path / "raw" / "batch_roto").mkdir(parents=True)

    ready = [b["batch_id"] for b in list_ready_batches(tmp_path)]
    assert ready == ["batch_01", "batch_02"]

    mark_batch_applied(tmp_path, "batch_01")
    pending = [b["batch_id"] for b in list_pending_warehouse_batches(tmp_path)]
    assert pending == ["batch_02"]


def test_mark_batch_applied_preserva_separacion_extraction_vs_warehouse(tmp_path: Path) -> None:
    write_batch(tmp_path, "b_sep", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=10, total=1)
    state = load_state(tmp_path)
    state["extraction"]["last_cambio_seq"] = 50
    state["warehouse"]["pending_batches"] = ["b_sep"]
    save_state(tmp_path, state)

    updated = mark_batch_applied(tmp_path, "b_sep")
    assert updated["extraction"]["last_cambio_seq"] == 50
    assert updated["warehouse"]["last_applied_cambio_seq"] == 10
    assert updated["warehouse"]["last_applied_batch_id"] == "b_sep"
    assert updated["warehouse"]["pending_batches"] == []
    assert updated["warehouse"]["applied_batches"] == ["b_sep"]


def test_mark_batch_applied_obsoleto_no_retrocede_corte_warehouse(tmp_path: Path) -> None:
    write_batch(tmp_path, "b_new", [cita(1, cambio_seq=20)], mode="incremental", lower=10, upper=20, total=1)
    write_batch(tmp_path, "b_old", [cita(2, cambio_seq=5)], mode="incremental", lower=0, upper=5, total=1)
    mark_batch_applied(tmp_path, "b_new")
    state = mark_batch_applied(tmp_path, "b_old", obsolete=True)
    assert state["warehouse"]["last_applied_cambio_seq"] == 20
    assert state["warehouse"]["last_applied_batch_id"] == "b_new"
    assert "b_old" in state["warehouse"]["applied_batches"]


def test_mark_batch_applied_rechaza_mismo_lote_con_otro_manifiesto(tmp_path: Path) -> None:
    write_batch(tmp_path, "b_dup", [cita(1, cambio_seq=1)], mode="initial", lower=0, upper=1, total=1)
    mark_batch_applied(tmp_path, "b_dup", sha256="a" * 64, validate=False)
    with pytest.raises(BatchManifestError, match="otro manifiesto"):
        mark_batch_applied(tmp_path, "b_dup", sha256="b" * 64, validate=False)


# ---------------------------------------------------------------------------
# 3. Bloqueos de publicación y escritura atómica JSON (E2-8, CA4)
# ---------------------------------------------------------------------------


def test_initialize_locks_crea_archivos_legibles_y_es_idempotente(tmp_path: Path) -> None:
    control = tmp_path / "control"
    initialize_locks(control)
    initialize_locks(control)
    for name in ("pipeline.lock", "queries.lock"):
        lock_file = control / name
        assert lock_file.is_file()
        mode = stat.S_IMODE(lock_file.stat().st_mode)
        assert mode & stat.S_IROTH, f"{name} debe ser legible por usuarios no-root (spark)"


def test_lock_exclusivo_bloquea_segundo_escritor_y_lector_no_bloqueante(tmp_path: Path) -> None:
    control = tmp_path / "control"
    initialize_locks(control)
    lock_file = control / "queries.lock"

    with lock(lock_file, fcntl.LOCK_EX):
        with pytest.raises(BlockingIOError):
            with lock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB):
                pass
        with pytest.raises(BlockingIOError):
            with lock(lock_file, fcntl.LOCK_SH | fcntl.LOCK_NB, read_only=True):
                pass


def test_lock_compartido_permite_multiples_lectores_concurrentes(tmp_path: Path) -> None:
    control = tmp_path / "control"
    initialize_locks(control)
    lock_file = control / "queries.lock"

    with lock(lock_file, fcntl.LOCK_SH | fcntl.LOCK_NB, read_only=True):
        with lock(lock_file, fcntl.LOCK_SH | fcntl.LOCK_NB, read_only=True):
            pass


def test_write_json_y_read_json_atomicos_sin_residuos(tmp_path: Path) -> None:
    target = tmp_path / "publishing.json"
    payload = {"batch_id": "b1", "entries": [{"table": "fact_cita", "month": "2026-10"}]}
    write_json(target, payload)
    assert read_json(target) == payload
    assert [p.name for p in tmp_path.iterdir()] == ["publishing.json"]
