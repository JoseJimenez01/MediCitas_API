"""Pruebas automatizadas de Etapa 2 — E2-1, E2-2, E2-3, E2-10, CA2 y CA4.

Verifica contra el stack real (PostgreSQL + Keycloak + API + volumen persistente):
- E2-1 / E2-10: cuenta de permisos minimos (sin PII, sin acceso a tablas base),
  versionamiento monotonico y prohibicion de borrado fisico de citas.
- E2-2 / CA2: deteccion de altas y modificaciones (cancelacion, reprogramacion y
  desenlace), corte consistente bajo escrituras concurrentes y desempate de marcas
  temporales identicas via cambio_seq.
- E2-3 / CA4: persistencia de lotes crudos con manifiesto, integridad SHA-256,
  rechazo de escrituras incompletas, avance seguro del watermark y separacion
  entre estado de extraccion y estado de aplicacion al warehouse.
"""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq
import pytest
import requests

from olap.extract.extractor import ExtractionFaultError, run_extraction
from olap.extract.schemas import ENTITY_SCHEMAS, FORBIDDEN_PII_COLUMNS
from olap.extract.state import (
    MANIFEST_FILENAME,
    BatchManifestError,
    list_pending_warehouse_batches,
    list_ready_batches,
    load_state,
    mark_batch_applied,
    validate_batch_directory,
)

API_BASE_URL = os.environ.get("TEST_API_BASE_URL", "http://api:8080").rstrip("/")
KC_TOKEN_URL = os.environ.get(
    "TEST_KEYCLOAK_TOKEN_URL",
    "http://auth:8080/realms/medicitas/protocol/openid-connect/token",
)
KC_CLIENT_ID = os.environ.get("TEST_CLIENT_ID", "medicitas-api")
MED_TEST_PASSWORD = os.environ.get("MED_TEST_PASSWORD", "MediCitas123!")

PG_HOST = os.environ.get("POSTGRES_HOST", "bd")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "medicitasdb")
OLAP_USER = os.environ.get("OLAP_DB_USER", "medicitas_olap")
OLAP_PASSWORD = os.environ.get("OLAP_DB_PASSWORD", "medicitas-olap-local-pass")
ADMIN_USER = os.environ.get("TEST_DB_ADMIN_USER", "postgres")
ADMIN_PASSWORD = os.environ.get("TEST_DB_ADMIN_PASSWORD", "secretodesk")


def _olap_dsn() -> str:
    return f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={OLAP_USER} password={OLAP_PASSWORD}"


def _admin_dsn() -> str:
    return f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={ADMIN_USER} password={ADMIN_PASSWORD}"


def _get_token(username: str) -> str:
    resp = requests.post(
        KC_TOKEN_URL,
        data={
            "grant_type": "password",
            "client_id": KC_CLIENT_ID,
            "username": username,
            "password": MED_TEST_PASSWORD,
        },
        timeout=15,
    )
    assert resp.status_code == 200, f"Fallo token para {username}: {resp.status_code} {resp.text}"
    return resp.json()["access_token"]


def _api(method: str, path: str, token: str, payload: dict[str, Any] | None = None) -> requests.Response:
    return requests.request(
        method,
        f"{API_BASE_URL}{path}",
        headers={"Authorization": f"Bearer {token}"},
        json=payload,
        timeout=20,
    )


def _find_free_slots(token: str, professional_id: int, service_id: int, count: int, offset_days: int = 21) -> list[str]:
    """Busca espacios libres reales via GET /api/disponibilidad para crear citas deterministicas."""
    slots: list[str] = []
    day = date.today() + timedelta(days=offset_days)
    for _ in range(45):
        if day.isoweekday() <= 5:
            resp = _api(
                "GET",
                f"/api/disponibilidad?profesionalId={professional_id}&servicioId={service_id}&fecha={day.isoformat()}",
                token,
            )
            assert resp.status_code == 200, resp.text
            for slot in resp.json().get("espacios", []):
                slots.append(slot["inicio"])
                if len(slots) >= count:
                    return slots
        day += timedelta(days=1)
    raise AssertionError(f"No se encontraron {count} espacios libres para profesional {professional_id}.")


def test_e2_1_e2_10_least_privilege_no_pii_and_no_physical_delete(tmp_path: Path) -> None:
    """E2-1 + E2-10: cuenta OLAP solo lee vistas sin PII y cita prohibe borrado fisico."""
    with psycopg.connect(_olap_dsn()) as conn:
        with conn.cursor() as cur:
            # Puede leer las 4 vistas analiticas autorizadas
            for spec in ENTITY_SCHEMAS.values():
                cur.execute(f"SELECT COUNT(*) FROM {spec.view_name}")
                assert cur.fetchone()[0] > 0

            # No tiene permiso sobre tablas base ni tablas con PII
            for forbidden in ("paciente", "nota_clinica", "registro_auditoria", "usuario", "cita", "db_error"):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    cur.execute(f"SELECT * FROM {forbidden} LIMIT 1")
                conn.rollback()

            # No tiene permiso de escritura ni borrado
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                cur.execute("DELETE FROM v_olap_citas WHERE id_cita = -1")
            conn.rollback()

    # E2-1: ni siquiera un usuario administrativo puede borrar fisicamente una cita
    with psycopg.connect(_admin_dsn()) as conn:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                cur.execute("DELETE FROM cita WHERE id = (SELECT id FROM cita LIMIT 1)")
            conn.rollback()

    # Verificar que los Parquet extraidos no contienen ninguna columna PII prohibida
    result = run_extraction(mode="initial", base_dir=tmp_path, dsn=_olap_dsn())
    for entity_name, spec in ENTITY_SCHEMAS.items():
        table = pq.read_table(result.batch_dir / spec.filename)
        assert tuple(table.schema.names) == spec.columns()
        assert FORBIDDEN_PII_COLUMNS.isdisjoint(table.schema.names), f"PII filtrada en {entity_name}"


def test_e2_1_e2_2_lifecycle_changes_and_monotonic_version(tmp_path: Path) -> None:
    """E2-1 + E2-2 + CA2: captura creacion, cancelacion, reprogramacion y desenlace."""
    token_recep = _get_token("recepcion1")

    # 0. Carga inicial como punto de corte base
    initial = run_extraction(mode="initial", base_dir=tmp_path, dsn=_olap_dsn())
    assert initial.extracted_citas > 0
    assert initial.extracted_citas == initial.total_citas_at_cutoff

    slots = _find_free_slots(token_recep, professional_id=1, service_id=1, count=4, offset_days=28)

    # 1. Crear cita via API -> debe aparecer en siguiente lote con version=1, estado='reservada'
    r_create = _api(
        "POST",
        "/api/citas",
        token_recep,
        {"pacienteId": 1, "profesionalId": 1, "servicioId": 1, "inicio": slots[0]},
    )
    assert r_create.status_code == 201, r_create.text
    cita_cancel_id = r_create.json()["id"]

    batch_create = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    citas_create = pq.read_table(batch_create.batch_dir / "citas.parquet").to_pylist()
    rec_create = next(r for r in citas_create if r["id_clinica"] == 1 and r["id_cita"] == cita_cancel_id)
    assert rec_create["estado"] == "reservada"
    assert rec_create["version"] == 1
    assert rec_create["cambio_seq"] > initial.to_cambio_seq

    # 2. Cancelar la misma cita -> debe aparecer con version=2, estado='cancelada' y nuevo cambio_seq
    r_cancel = _api(
        "POST",
        f"/api/citas/{cita_cancel_id}/cancelar",
        token_recep,
        {"motivo": "Prueba incremental E2-2"},
    )
    assert r_cancel.status_code == 200, r_cancel.text

    batch_cancel = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    citas_cancel = pq.read_table(batch_cancel.batch_dir / "citas.parquet").to_pylist()
    rec_cancel = next(r for r in citas_cancel if r["id_clinica"] == 1 and r["id_cita"] == cita_cancel_id)
    assert rec_cancel["estado"] == "cancelada"
    assert rec_cancel["motivo_cancelada"] == "Prueba incremental E2-2"
    assert rec_cancel["version"] == 2
    assert rec_cancel["cambio_seq"] > rec_create["cambio_seq"]

    # 3. Reprogramar una cita -> el lote debe reflejar origen (reprogramada, v2) y sucesora (reservada, v1)
    r_c2 = _api(
        "POST",
        "/api/citas",
        token_recep,
        {"pacienteId": 2, "profesionalId": 1, "servicioId": 1, "inicio": slots[1]},
    )
    assert r_c2.status_code == 201, r_c2.text
    cita_orig_id = r_c2.json()["id"]
    run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())

    r_reprog = _api(
        "POST",
        f"/api/citas/{cita_orig_id}/reprogramar",
        token_recep,
        {"profesionalId": 1, "servicioId": 1, "inicio": slots[2]},
    )
    assert r_reprog.status_code == 200, r_reprog.text
    cita_nueva_id = r_reprog.json()["id"]

    batch_reprog = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    citas_reprog = pq.read_table(batch_reprog.batch_dir / "citas.parquet").to_pylist()
    rec_orig = next(r for r in citas_reprog if r["id_clinica"] == 1 and r["id_cita"] == cita_orig_id)
    rec_new = next(r for r in citas_reprog if r["id_clinica"] == 1 and r["id_cita"] == cita_nueva_id)
    assert rec_orig["estado"] == "reprogramada"
    assert rec_orig["version"] == 2
    assert rec_new["estado"] == "reservada"
    assert rec_new["id_cita_origen"] == cita_orig_id
    assert rec_new["version"] == 1

    # 4. Registrar desenlace (atendida) en una cita pasada reservada -> version incrementa y entra al lote
    with psycopg.connect(_admin_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM cita "
                "WHERE id_clinica = 1 AND id_profesional = 1 AND estado = 'reservada' AND hora_inicio < now() "
                "ORDER BY hora_inicio DESC LIMIT 1"
            )
            row = cur.fetchone()
    assert row is not None, "Se esperaba al menos una cita pasada reservada en la semilla."
    past_cita_id = int(row[0])

    r_desenlace = _api("POST", f"/api/citas/{past_cita_id}/desenlace", token_recep, {"estado": "atendida"})
    assert r_desenlace.status_code == 200, r_desenlace.text

    batch_desenlace = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    citas_des = pq.read_table(batch_desenlace.batch_dir / "citas.parquet").to_pylist()
    rec_des = next(r for r in citas_des if r["id_clinica"] == 1 and r["id_cita"] == past_cita_id)
    assert rec_des["estado"] == "atendida"
    assert rec_des["version"] >= 2


def test_e2_2_concurrent_writers_and_timestamp_ties_no_gaps(tmp_path: Path) -> None:
    """E2-2 + CA4: sin huecos ante escrituras concurrentes ni empates de marca temporal."""
    token_recep = _get_token("recepcion1")
    run_extraction(mode="initial", base_dir=tmp_path, dsn=_olap_dsn())

    slots = _find_free_slots(token_recep, professional_id=1, service_id=1, count=6, offset_days=45)

    # Parte A: escrituras concurrentes via API mientras corre la extraccion incremental
    def create_one(idx: int) -> int:
        resp = _api(
            "POST",
            "/api/citas",
            token_recep,
            {"pacienteId": 10 + idx, "profesionalId": 1, "servicioId": 1, "inicio": slots[idx]},
        )
        assert resp.status_code == 201, resp.text
        return int(resp.json()["id"])

    with ThreadPoolExecutor(max_workers=5) as pool:
        writer_futures = [pool.submit(create_one, i) for i in range(4)]
        mid_batch = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
        created_ids = [f.result() for f in writer_futures]

    final_batch = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    extracted_ids: set[int] = set()
    for batch in (mid_batch, final_batch):
        for r in pq.read_table(batch.batch_dir / "citas.parquet").to_pylist():
            if r["id_clinica"] == 1:
                extracted_ids.add(r["id_cita"])

    assert set(created_ids).issubset(extracted_ids), (
        f"Se perdieron citas durante concurrencia: faltantes={set(created_ids) - extracted_ids}"
    )

    # Parte B: empate exacto en actualizada_en (misma transaccion SQL -> mismo now())
    # Cancela 2 citas creadas en la misma transaccion para forzar identico actualizada_en.
    with psycopg.connect(_admin_dsn(), autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM usuario WHERE id_clinica = 1 AND id_rol = 3 LIMIT 1")
            recep_uid = cur.fetchone()[0]
            cur.execute(
                "UPDATE cita SET estado = 'cancelada', motivo_cancelada = 'Empate TS', id_usuario_cancelo = %s "
                "WHERE id_clinica = 1 AND id = ANY(%s)",
                (recep_uid, created_ids[:2]),
            )
        conn.commit()

    tie_batch = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    tie_rows = [
        r
        for r in pq.read_table(tie_batch.batch_dir / "citas.parquet").to_pylist()
        if r["id_clinica"] == 1 and r["id_cita"] in created_ids[:2]
    ]
    assert len(tie_rows) == 2
    # Ambos comparten actualizada_en identico pero tienen cambio_seq estrictamente distintos
    assert tie_rows[0]["actualizada_en_utc"] == tie_rows[1]["actualizada_en_utc"]
    assert tie_rows[0]["cambio_seq"] != tie_rows[1]["cambio_seq"]
    assert all(r["estado"] == "cancelada" and r["version"] == 2 for r in tie_rows)


def test_e2_3_recoverable_batches_fault_injection_and_state_separation(tmp_path: Path) -> None:
    """E2-3 + CA4: lotes incompletos no son validos, watermark no avanza tras falla y estado DW separado."""
    token_recep = _get_token("recepcion1")

    base_batch = run_extraction(mode="initial", base_dir=tmp_path, dsn=_olap_dsn())
    wm_after_initial = load_state(tmp_path)["extraction"]["last_cambio_seq"]
    assert wm_after_initial == base_batch.to_cambio_seq

    slots = _find_free_slots(token_recep, professional_id=1, service_id=1, count=2, offset_days=65)
    r_create = _api(
        "POST",
        "/api/citas",
        token_recep,
        {"pacienteId": 20, "profesionalId": 1, "servicioId": 1, "inicio": slots[0]},
    )
    assert r_create.status_code == 201, r_create.text
    cita_id = int(r_create.json()["id"])

    # 1. Falla a mitad de escritura: queda .tmp_*, NO se considera lote listo y NO avanza watermark
    with pytest.raises(ExtractionFaultError):
        run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn(), fail_at="mid_write")

    assert load_state(tmp_path)["extraction"]["last_cambio_seq"] == wm_after_initial
    assert [b["batch_id"] for b in list_ready_batches(tmp_path)] == [base_batch.batch_id]
    tmp_dirs = [p for p in (tmp_path / "raw").iterdir() if p.name.startswith(".tmp_")]
    assert len(tmp_dirs) == 1
    with pytest.raises(BatchManifestError):
        validate_batch_directory(tmp_dirs[0])

    # 2. Falla antes de promover directorio: tampoco avanza watermark ni expone lote incompleto
    with pytest.raises(ExtractionFaultError):
        run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn(), fail_at="before_commit_dir")

    assert load_state(tmp_path)["extraction"]["last_cambio_seq"] == wm_after_initial
    assert [b["batch_id"] for b in list_ready_batches(tmp_path)] == [base_batch.batch_id]

    # 3. Reintento limpio: retoma desde el ultimo punto de control seguro y captura la cita sin perdida
    recovered = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    rec_rows = pq.read_table(recovered.batch_dir / "citas.parquet").to_pylist()
    assert any(r["id_clinica"] == 1 and r["id_cita"] == cita_id for r in rec_rows)
    assert load_state(tmp_path)["extraction"]["last_cambio_seq"] == recovered.to_cambio_seq

    # Verificar contenido completo del manifiesto (E2-3)
    manifest = json.loads((recovered.batch_dir / MANIFEST_FILENAME).read_text(encoding="utf-8"))
    assert manifest["status"] == "COMPLETE"
    assert manifest["window"]["from_cambio_seq"] == wm_after_initial
    assert manifest["window"]["to_cambio_seq"] == recovered.to_cambio_seq
    assert set(manifest["files"].keys()) == set(ENTITY_SCHEMAS.keys())
    assert set(manifest["schemas"].keys()) == set(ENTITY_SCHEMAS.keys())

    # 4. Separacion de estado: extraccion ya avanzo, pero warehouse mantiene ambos lotes pendientes
    pending_before = [b["batch_id"] for b in list_pending_warehouse_batches(tmp_path)]
    assert pending_before == [base_batch.batch_id, recovered.batch_id]
    assert load_state(tmp_path)["warehouse"]["last_applied_batch_id"] is None

    # Aplicar solo el lote inicial al warehouse: el segundo sigue pendiente y el watermark de extraccion no cambia
    state_after_apply = mark_batch_applied(tmp_path, base_batch.batch_id)
    assert state_after_apply["warehouse"]["last_applied_batch_id"] == base_batch.batch_id
    assert state_after_apply["extraction"]["last_cambio_seq"] == recovered.to_cambio_seq
    assert [b["batch_id"] for b in list_pending_warehouse_batches(tmp_path)] == [recovered.batch_id]

    # 5. Falla tras promover lote pero antes de avanzar watermark: el siguiente reintento relee sin perder datos
    r_create2 = _api(
        "POST",
        "/api/citas",
        token_recep,
        {"pacienteId": 21, "profesionalId": 1, "servicioId": 1, "inicio": slots[1]},
    )
    assert r_create2.status_code == 201, r_create2.text
    cita2_id = int(r_create2.json()["id"])

    wm_before_f3 = load_state(tmp_path)["extraction"]["last_cambio_seq"]
    with pytest.raises(ExtractionFaultError):
        run_extraction(
            mode="incremental",
            base_dir=tmp_path,
            dsn=_olap_dsn(),
            fail_at="after_manifest_before_watermark",
        )
    assert load_state(tmp_path)["extraction"]["last_cambio_seq"] == wm_before_f3

    retry_batch = run_extraction(mode="incremental", base_dir=tmp_path, dsn=_olap_dsn())
    retry_rows = pq.read_table(retry_batch.batch_dir / "citas.parquet").to_pylist()
    assert any(r["id_clinica"] == 1 and r["id_cita"] == cita2_id for r in retry_rows)

    # 6. Deteccion de corrupcion (checksum SHA-256)
    corrupted_file = retry_batch.batch_dir / "clinicas.parquet"
    original_bytes = corrupted_file.read_bytes()
    corrupted_file.write_bytes(original_bytes + b"corrupt")
    with pytest.raises(BatchManifestError):
        validate_batch_directory(retry_batch.batch_dir)
    corrupted_file.write_bytes(original_bytes)
    assert validate_batch_directory(retry_batch.batch_dir)["status"] == "COMPLETE"
