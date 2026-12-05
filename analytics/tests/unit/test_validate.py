"""Pruebas unitarias de validación pura (sin Spark ni stack levantado).

Cubren el contrato del manifiesto, la decisión de ventana/idempotencia que usa
tanto el CLI como el DAG, y el escritor único del estado `warehouse`.

Se ejecutan con pytest en la imagen del extractor:
    docker compose --profile olap run --rm --entrypoint pytest olap-extractor \
        -q tests/unit/test_validate.py
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

from config import SCHEMA_VERSION
from extract.state import (
    DEFAULT_STATE_TEMPLATE,
    MANIFEST_FILENAME,
    BatchManifestError,
    load_state,
    mark_batch_applied,
    save_state,
)
from validate.batch import MANIFEST, load_manifest, sha256
from validate.window import classify_batch, journal_info

BATCH = "batch_20260101T000000Z_incremental_abc12345"
CUTOFF_TS = "2026-01-05T12:00:00+00:00"


def _manifest(
    *,
    batch_id: str = BATCH,
    mode: str = "incremental",
    lower: int = 1,
    upper: int = 5,
    cutoff_ts: str = CUTOFF_TS,
    status: str = "COMPLETE",
    schema_version: str = SCHEMA_VERSION,
) -> dict:
    return {
        "batch_id": batch_id,
        "mode": mode,
        "status": status,
        "schema_version": schema_version,
        "window": {
            "from_cambio_seq": lower,
            "to_cambio_seq": upper,
            "cutoff_ts_utc": cutoff_ts,
        },
        "row_counts": {"citas": 2},
        "files": {},
    }


def _write_manifest(raw: Path, manifest: dict, directory_name: str | None = None) -> Path:
    directory = raw / (directory_name or manifest["batch_id"])
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / MANIFEST
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def _state(*, confirmed: int = 10) -> dict:
    state = copy.deepcopy(DEFAULT_STATE_TEMPLATE)
    state["extraction"]["last_cambio_seq"] = confirmed
    return state


def test_sha256_and_load_manifest(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    path = _write_manifest(raw, _manifest())
    directory, manifest, checksum = load_manifest(raw, BATCH)

    assert directory == raw / BATCH
    assert manifest["status"] == "COMPLETE"
    assert checksum == hashlib.sha256(path.read_bytes()).hexdigest()
    assert sha256(path) == checksum


def test_sha256_detects_manifest_change(tmp_path: Path) -> None:
    path = _write_manifest(tmp_path / "raw", _manifest())
    before = sha256(path)
    path.write_text(json.dumps(_manifest(upper=6)), encoding="utf-8")
    assert sha256(path) != before


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"status": "IN_PROGRESS"}, "no está completo"),
        ({"batch_id": "otro_lote"}, "identidad es inconsistente"),
        ({"schema_version": "2.0.0"}, "Versión de lote no admitida"),
        ({"mode": "desconocido"}, "Modo o ventana inválidos"),
        ({"lower": 7, "upper": 5}, "Modo o ventana inválidos"),
        ({"mode": "initial", "lower": 1, "upper": 5}, "límite inferior igual a cero"),
    ],
)
def test_load_manifest_rechaza_manifiesto_invalido(
    tmp_path: Path, changes: dict, message: str
) -> None:
    manifest = _manifest(**changes)
    if "lower" in changes:
        manifest["window"]["from_cambio_seq"] = changes["lower"]
        manifest["window"]["to_cambio_seq"] = changes["upper"]
    raw = tmp_path / "raw"
    _write_manifest(raw, manifest, directory_name=BATCH)
    with pytest.raises(ValueError, match=message):
        load_manifest(raw, BATCH)


def test_load_manifest_rechaza_lote_inexistente(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="No hay manifiesto"):
        load_manifest(tmp_path / "raw", BATCH)


def test_load_manifest_rechaza_id_de_lote_invalido(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="No hay manifiesto"):
        load_manifest(tmp_path / "raw", "lote con espacio")


def test_journal_info() -> None:
    info = journal_info(BATCH, _manifest(), "abc123")
    assert info == {
        "batch_id": BATCH,
        "sha256": "abc123",
        "mode": "incremental",
        "cutoff": 5,
        "cutoff_time": CUTOFF_TS,
        "completed": [],
    }


def test_classify_initial() -> None:
    decision = classify_batch(_state(), _manifest(mode="initial", lower=0), BATCH, "abc")
    assert decision["accion"] == "inicial"


def test_classify_exige_corte_confirmado() -> None:
    with pytest.raises(ValueError, match="todavía no ha confirmado"):
        classify_batch(_state(confirmed=4), _manifest(upper=5), BATCH, "abc")


def test_classify_ya_aplicado() -> None:
    state = _state()
    state["warehouse"]["applied_batches"] = [BATCH]
    state["warehouse"]["manifest_sha256_by_batch"] = {BATCH: "abc123"}
    decision = classify_batch(state, _manifest(), BATCH, "abc123")
    assert decision["accion"] == "ya_aplicado"


def test_classify_ya_aplicado_con_otro_manifiesto() -> None:
    state = _state()
    state["warehouse"]["applied_batches"] = [BATCH]
    state["warehouse"]["manifest_sha256_by_batch"] = {BATCH: "otro"}
    with pytest.raises(ValueError, match="no coincide con su manifiesto"):
        classify_batch(state, _manifest(), BATCH, "abc123")


def test_classify_incremental() -> None:
    state = _state()
    state["warehouse"].update(
        last_applied_batch_id="historico-01",
        last_applied_cambio_seq=5,
        applied_batches=["historico-01"],
    )
    decision = classify_batch(state, _manifest(lower=5, upper=8), BATCH, "abc")
    assert decision["accion"] == "incremental"
    assert decision["previous_cutoff"] == 5


def test_classify_rechaza_hueco() -> None:
    state = _state()
    state["warehouse"].update(
        last_applied_batch_id="historico-01", last_applied_cambio_seq=5
    )
    with pytest.raises(ValueError, match="Falta un lote anterior"):
        classify_batch(state, _manifest(lower=6, upper=8), BATCH, "abc")


def test_classify_corte_obsoleto_menor() -> None:
    state = _state()
    state["warehouse"].update(
        last_applied_batch_id="historico-01", last_applied_cambio_seq=5
    )
    decision = classify_batch(state, _manifest(lower=1, upper=4), BATCH, "abc")
    assert decision["accion"] == "obsoleto"


def test_classify_mismo_corte_con_marca_antigua() -> None:
    state = _state()
    state["warehouse"].update(
        last_applied_batch_id="historico-01",
        last_applied_cambio_seq=5,
        last_applied_cutoff_ts_utc="2026-01-06T00:00:00+00:00",
    )
    assert (
        classify_batch(state, _manifest(upper=5), BATCH, "abc")["accion"] == "obsoleto"
    )
    assert (
        classify_batch(
            state, _manifest(upper=5, cutoff_ts="2026-01-07T00:00:00+00:00"), BATCH, "abc"
        )["accion"]
        == "incremental"
    )


def test_classify_historico_duplicado_y_primer_incremental() -> None:
    state = _state()
    state["warehouse"]["last_applied_batch_id"] = "historico-01"
    with pytest.raises(ValueError, match="Ya hay un histórico publicado"):
        classify_batch(state, _manifest(mode="initial", lower=0), BATCH, "abc")

    sin_historico = _state()
    with pytest.raises(ValueError, match="Publica primero el histórico"):
        classify_batch(sin_historico, _manifest(), BATCH, "abc")


def test_mark_batch_applied_es_escritor_unico(tmp_path: Path) -> None:
    _write_manifest(tmp_path / "raw", _manifest())
    save_state(tmp_path, _state(confirmed=8))

    first = mark_batch_applied(
        tmp_path,
        BATCH,
        sha256="abc123",
        cutoff=5,
        cutoff_time=CUTOFF_TS,
        validate=False,
    )
    assert first["warehouse"]["applied_batches"] == [BATCH]
    assert first["warehouse"]["manifest_sha256_by_batch"] == {BATCH: "abc123"}
    assert first["warehouse"]["last_applied_cambio_seq"] == 5
    assert first["warehouse"]["last_applied_cutoff_ts_utc"] == CUTOFF_TS
    assert first["extraction"]["last_cambio_seq"] == 8

    repeated = mark_batch_applied(
        tmp_path,
        BATCH,
        sha256="abc123",
        cutoff=5,
        cutoff_time=CUTOFF_TS,
        validate=False,
    )
    assert repeated["warehouse"]["applied_batches"] == [BATCH]

    with pytest.raises(BatchManifestError, match="otro manifiesto"):
        mark_batch_applied(tmp_path, BATCH, sha256="otro", validate=False)

    obsolete_id = "batch_obsoleto"
    _write_manifest(tmp_path / "raw", _manifest(batch_id=obsolete_id, upper=4))
    after = mark_batch_applied(
        tmp_path,
        obsolete_id,
        sha256="xyz",
        cutoff=4,
        cutoff_time=CUTOFF_TS,
        obsolete=True,
        validate=False,
    )
    assert obsolete_id in after["warehouse"]["applied_batches"]
    assert after["warehouse"]["last_applied_batch_id"] == BATCH
    assert after["warehouse"]["last_applied_cambio_seq"] == 5
    assert load_state(tmp_path)["warehouse"]["last_applied_batch_id"] == BATCH
