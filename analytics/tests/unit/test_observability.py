"""Pruebas del registro JSONL de ejecuciones del DAG."""

from __future__ import annotations

import json
from pathlib import Path

from observability import read_run_metrics, write_run_metric


def _record(batch: str, estado: str) -> dict:
    return {
        "dag_run_id": f"manual__{batch}",
        "dag_id": "medicitas_olap",
        "batch_id": batch,
        "estado": estado,
        "metricas": {"leidos": {"citas": 2}, "aplicados": 2},
    }


def test_escribe_y_lee_una_ejecucion(tmp_path: Path) -> None:
    target = tmp_path / "metrics" / "dag_runs.jsonl"
    path = write_run_metric(_record("batch_1", "aplicado"), target)

    assert path == target
    lines = read_run_metrics(target)
    assert len(lines) == 1
    assert lines[0]["batch_id"] == "batch_1"
    assert lines[0]["metricas"]["aplicados"] == 2
    assert target.read_text(encoding="utf-8").endswith("\n")


def test_acumula_ejecuciones_en_orden(tmp_path: Path) -> None:
    target = tmp_path / "dag_runs.jsonl"
    write_run_metric(_record("batch_1", "aplicado"), target)
    write_run_metric(_record("batch_2", "obsoleto"), target)

    records = read_run_metrics(target)
    assert [record["batch_id"] for record in records] == ["batch_1", "batch_2"]
    assert [record["estado"] for record in records] == ["aplicado", "obsoleto"]


def test_archivo_inexistente_devuelve_lista_vacia(tmp_path: Path) -> None:
    assert read_run_metrics(tmp_path / "sin_archivo.jsonl") == []


def test_registro_contiene_cantidades_tiempos_y_estado(tmp_path: Path) -> None:
    target = tmp_path / "dag_runs.jsonl"
    write_run_metric(
        {
            "dag_run_id": "manual__1",
            "dag_id": "medicitas_olap",
            "batch_id": "batch_1",
            "modo": "incremental",
            "estado": "aplicado",
            "inicio": "2026-12-05T00:00:00+00:00",
            "fin": "2026-12-05T00:01:00+00:00",
            "duracion_total_s": 60.0,
            "tareas": {"extraer": {"duracion_s": 1.0}},
            "metricas": {
                "leidos": {"citas": 2},
                "validos": {"citas": 2},
                "rechazados": {"total": 0},
                "aplicados": 2,
            },
            "indicadores": {"citas": 2},
            "periodo": {"desde": "2026-01-01", "hasta": "2026-02-01"},
        },
        target,
    )
    record = read_run_metrics(target)[0]
    for field in (
        "dag_run_id",
        "batch_id",
        "estado",
        "tareas",
        "metricas",
        "indicadores",
        "periodo",
        "duracion_total_s",
    ):
        assert field in record


def test_lineas_son_json_valido(tmp_path: Path) -> None:
    target = tmp_path / "dag_runs.jsonl"
    write_run_metric(_record("batch_1", "aplicado"), target)
    for line in target.read_text(encoding="utf-8").splitlines():
        assert isinstance(json.loads(line), dict)
