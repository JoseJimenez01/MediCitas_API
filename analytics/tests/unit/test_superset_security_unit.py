"""Pruebas unitarias de seguridad, roles mínimos y export de Superset (E2-10, E2-11).

Audita de forma estática/unitaria (sin requerir levantar Superset):
- ``bootstrap_superset.py``: parseo de IDs de clínica y conjunto de permisos
  de mínimo privilegio (ausencia total de SQL Lab, edición de datasets/RLS/
  conexiones/dashboards/charts y accesos globales).
- ``superset_config.py``: configuración ``NullCache``, ``DASHBOARD_RBAC`` y
  clasificación de rutas de datos bloqueables durante publicación.
- ``tablero-superset.zip``: conexión Spark SQL con SQL Lab/DML/CTAS deshabilitados,
  datasets ``v_citas`` y ``v_ultima_carga``, y los 5 gráficos esperados.

Se ejecuta en ``olap-extractor``:
    docker compose --profile olap run --rm --entrypoint pytest olap-extractor \
        -v /app/tests/unit/test_superset_security_unit.py
"""

from __future__ import annotations

import importlib.util
import zipfile
from pathlib import Path

import pytest

SUPERSET_DIR = Path("/opt/medicitas/superset")
if not SUPERSET_DIR.is_dir():
    SUPERSET_DIR = Path(__file__).resolve().parents[2] / "superset"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


BOOTSTRAP = _load_module("bootstrap_superset_test", SUPERSET_DIR / "bootstrap_superset.py")


# ---------------------------------------------------------------------------
# 1. Validación de IDs de clínica y permisos mínimos en bootstrap_superset.py
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1", [1]),
        ("1,2,3", [1, 2, 3]),
        (" 1 , 2 , 2 , 3 , ", [1, 2, 3]),
        ("1,2,3,4,5,6", [1, 2, 3, 4, 5, 6]),
    ],
)
def test_parse_clinic_ids_validos(raw: str, expected: list[int]) -> None:
    assert BOOTSTRAP._parse_clinic_ids(raw) == expected


@pytest.mark.parametrize("raw", ["", " , ", "0", "-1", "1,0,2", "abc"])
def test_parse_clinic_ids_rechaza_entradas_invalidas(raw: str) -> None:
    with pytest.raises(ValueError):
        BOOTSTRAP._parse_clinic_ids(raw)


@pytest.mark.parametrize(
    "forbidden",
    [
        ("can_sqllab", "Superset"),
        ("can_execute_sql_query", "SQLLab"),
        ("menu_access", "SQL Lab"),
        ("all_datasource_access", "all_datasource_access"),
        ("all_database_access", "all_database_access"),
        ("can_write", "Dataset"),
        ("can_write", "Database"),
        ("can_read", "Database"),
        ("can_write", "RowLevelSecurity"),
        ("can_read", "RowLevelSecurity"),
        ("can_write", "Dashboard"),
        ("can_write", "Chart"),
        ("can_add", "SavedQuery"),
        ("can_edit", "SavedQuery"),
        ("can_delete", "SavedQuery"),
        ("can_estimate_query_cost", "SQLLab"),
        ("can_format_sql", "SQLLab"),
    ],
)
def test_permisos_clinica_excluyen_privilegios_prohibidos(forbidden: tuple[str, str]) -> None:
    assert forbidden not in BOOTSTRAP.CLINIC_BASE_PERMISSIONS


def test_permisos_clinica_incluyen_lectura_minima_y_csrf() -> None:
    perms = set(BOOTSTRAP.CLINIC_BASE_PERMISSIONS)
    for required in (
        ("can_dashboard", "Superset"),
        ("can_explore", "Superset"),
        ("can_read", "Dashboard"),
        ("can_read", "Chart"),
        ("can_read", "Dataset"),
        ("can_read", "SecurityRestApi"),
    ):
        assert required in perms


def test_datasets_autorizados_solo_vistas_no_tablas_base() -> None:
    assert BOOTSTRAP.ALLOWED_DATASETS == ("v_citas", "v_ultima_carga")
    assert BOOTSTRAP.DASHBOARD_SLUG == "medicitas-olap"
    for forbidden_table in ("fact_cita", "dim_profesional", "dim_clinica", "dim_servicio"):
        assert forbidden_table not in BOOTSTRAP.ALLOWED_DATASETS


# ---------------------------------------------------------------------------
# 2. Política de caché, RBAC y rutas protegidas en superset_config.py
# ---------------------------------------------------------------------------


def test_superset_config_desactiva_cache_y_activa_dashboard_rbac() -> None:
    code = (SUPERSET_DIR / "superset_config.py").read_text(encoding="utf-8")
    assert 'CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}' in code
    assert 'DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}' in code
    assert "RESULTS_BACKEND = None" in code
    assert '"GLOBAL_ASYNC_QUERIES": False' in code
    assert '"DASHBOARD_RBAC": True' in code
    assert 'response.headers["Cache-Control"] = "no-store"' in code
    assert "/api/v1/datasource/" in code


# ---------------------------------------------------------------------------
# 3. Integridad y endurecimiento del paquete tablero-superset.zip
# ---------------------------------------------------------------------------


def test_tablero_superset_zip_contiene_conexion_endurecida_datasets_y_5_charts() -> None:
    zip_path = SUPERSET_DIR / "dashboards" / "tablero-superset.zip"
    assert zip_path.is_file()
    with zipfile.ZipFile(zip_path) as zf:
        names = zf.namelist()
        charts = [n for n in names if "/charts/" in n and n.endswith(".yaml")]
        datasets = [n for n in names if "/datasets/" in n and n.endswith(".yaml")]
        databases = [n for n in names if "/databases/" in n and n.endswith(".yaml")]
        dashboards = [n for n in names if "/dashboards/" in n and n.endswith(".yaml")]

        assert len(charts) == 5
        assert len(datasets) == 2
        assert len(databases) == 1
        assert len(dashboards) == 1

        db_yaml = zf.read(databases[0]).decode("utf-8")
        assert "expose_in_sqllab: false" in db_yaml
        assert "allow_run_async: false" in db_yaml
        assert "allow_ctas: false" in db_yaml
        assert "allow_cvas: false" in db_yaml
        assert "allow_dml: false" in db_yaml
        assert "allow_file_upload: false" in db_yaml

        v_citas_file = next(n for n in datasets if n.endswith("/v_citas.yaml"))
        v_citas_yaml = zf.read(v_citas_file).decode("utf-8")
        assert "column_name: id_clinica" in v_citas_yaml
        assert "cache_timeout: -1" in v_citas_yaml
        for pii in ("id_paciente", "identificacion", "telefono", "correo", "nota"):
            assert f"column_name: {pii}" not in v_citas_yaml
