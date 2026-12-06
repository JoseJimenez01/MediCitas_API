"""Pruebas automatizadas de aislamiento y seguridad en Apache Superset (E2-10, E2-11, CA7).

Verifica contra una instancia en ejecución de Superset (por defecto ``http://localhost:8088``
o ``SUPERSET_BASE_URL``):
1. Aprovisionamiento automático de dashboard ``medicitas-olap``, 5 gráficos y reglas RLS.
2. Aislamiento por clínica con cuentas restringidas (``clinica1`` vs ``clinica2``) en
   gráficos del dashboard y consultas directas sobre ``v_citas``.
3. Resistencia a manipulación de parámetros/filtros (``id_clinica = 2``, ``IN [1,2,3]``,
   ``clinica = 'Clinica Heredia Norte'`` y ``extras.where = '1=1 OR id_clinica = 2'``).
4. Ausencia de fuga por caché entre clínicas y encabezado ``Cache-Control: no-store``.
5. Prohibición de SQL Lab, edición de datasets, reglas RLS, conexiones y dashboards/gráficos.
6. Bloqueo de acceso a otro dashboard restringido a un rol de otra clínica (``DASHBOARD_RBAC``).

Ejecución desde el contenedor Airflow (sin dependencias extra):
    docker compose exec -T -e SUPERSET_BASE_URL=http://superset:8088 \
        -e SUPERSET_ADMIN_PASSWORD=admin \
        -e SUPERSET_CLINIC_PASSWORD=MediCitasOlap123! \
        airflow python -m unittest -v /opt/medicitas/tests/test_superset_isolation_ca7.py
"""

from __future__ import annotations

import json
import os
import unittest
import urllib.error
import urllib.request
from typing import Any

SUPERSET_BASE_URL = os.environ.get("SUPERSET_BASE_URL", "http://localhost:8088").rstrip("/")
ADMIN_USER = os.environ.get("SUPERSET_ADMIN_USER", "admin")
ADMIN_PASSWORD = os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin")
CLINIC_PASSWORD = os.environ.get("SUPERSET_CLINIC_PASSWORD", "MediCitasOlap123!")


class SupersetClient:
    """Cliente HTTP mínimo (solo stdlib) para la API REST de Superset."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.access_token: str | None = None
        self.csrf_token: str | None = None
        self.cookies: list[str] = []

    def request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        include_csrf: bool = False,
    ) -> tuple[int, dict[str, str], Any]:
        url = f"{self.base_url}{path}"
        headers = {"Accept": "application/json"}
        data: bytes | None = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.access_token:
            headers["Authorization"] = f"Bearer {self.access_token}"
        if self.cookies:
            headers["Cookie"] = "; ".join(self.cookies)
        if include_csrf and self.csrf_token:
            headers["X-CSRFToken"] = self.csrf_token
            headers["Referer"] = f"{self.base_url}/"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                self._capture_cookies(resp.headers)
                raw = resp.read().decode("utf-8")
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, _parse_json(raw)
        except urllib.error.HTTPError as err:
            self._capture_cookies(err.headers)
            raw = err.read().decode("utf-8", errors="replace")
            return err.code, {k.lower(): v for k, v in err.headers.items()}, _parse_json(raw)

    def _capture_cookies(self, headers) -> None:
        if headers is None:
            return
        for raw in headers.get_all("Set-Cookie") or []:
            cookie_pair = raw.split(";", 1)[0].strip()
            name = cookie_pair.split("=", 1)[0]
            self.cookies = [c for c in self.cookies if not c.startswith(f"{name}=")]
            self.cookies.append(cookie_pair)

    def login(self, username: str, password: str) -> None:
        status, _, body = self.request(
            "POST",
            "/api/v1/security/login",
            {"username": username, "password": password, "provider": "db", "refresh": True},
        )
        if status != 200 or not isinstance(body, dict) or "access_token" not in body:
            raise AssertionError(
                f"Falló login en Superset para '{username}': HTTP {status} {body}"
            )
        self.access_token = body["access_token"]
        csrf_status, _, csrf_body = self.request("GET", "/api/v1/security/csrf_token/")
        if csrf_status == 200 and isinstance(csrf_body, dict):
            self.csrf_token = csrf_body.get("result")


def _parse_json(raw: str) -> Any:
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def _query_v_citas(
    client: SupersetClient,
    dataset_id: int,
    *,
    columns: list[str] | None = None,
    filters: list[dict[str, Any]] | None = None,
    extras_where: str | None = None,
) -> tuple[int, dict[str, str], Any]:
    query: dict[str, Any] = {
        "columns": columns or ["id_clinica", "clinica"],
        "metrics": ["citas"],
        "filters": filters or [],
        "row_limit": 1000,
    }
    if extras_where is not None:
        query["extras"] = {"where": extras_where}
    payload = {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [query],
        "result_format": "json",
        "result_type": "full",
    }
    return client.request("POST", "/api/v1/chart/data", payload, include_csrf=True)


class SupersetIsolationCA7Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.admin = SupersetClient(SUPERSET_BASE_URL)
        cls.admin.login(ADMIN_USER, ADMIN_PASSWORD)

        cls.clinica1 = SupersetClient(SUPERSET_BASE_URL)
        cls.clinica1.login("clinica1", CLINIC_PASSWORD)

        cls.clinica2 = SupersetClient(SUPERSET_BASE_URL)
        cls.clinica2.login("clinica2", CLINIC_PASSWORD)

        cls.clinica3 = SupersetClient(SUPERSET_BASE_URL)
        cls.clinica3.login("clinica3", CLINIC_PASSWORD)

        # Resolver IDs de dashboard, charts y datasets a través de la API administrativa.
        status, _, ds_body = cls.admin.request("GET", "/api/v1/dataset/")
        assert status == 200, f"Error listando datasets: {status} {ds_body}"
        datasets = {item["table_name"]: item for item in ds_body["result"]}
        assert "v_citas" in datasets, f"Falta dataset v_citas en Superset: {list(datasets)}"
        assert "v_ultima_carga" in datasets, "Falta dataset v_ultima_carga en Superset"
        cls.v_citas_id = int(datasets["v_citas"]["id"])
        cls.v_ultima_carga_id = int(datasets["v_ultima_carga"]["id"])

        dash_status, _, dash_body = cls.admin.request("GET", "/api/v1/dashboard/medicitas-olap")
        assert dash_status == 200, f"Falta dashboard medicitas-olap: {dash_status} {dash_body}"
        cls.dashboard_id = int(dash_body["result"]["id"])
        cls.dashboard_roles = {
            r["name"]: int(r["id"]) for r in dash_body["result"].get("roles", [])
        }

        charts_status, _, charts_body = cls.admin.request(
            "GET", f"/api/v1/dashboard/{cls.dashboard_id}/charts"
        )
        assert charts_status == 200, f"Error obteniendo gráficos: {charts_status} {charts_body}"
        cls.charts = charts_body["result"]

        db_status, _, db_body = cls.admin.request("GET", "/api/v1/database/")
        assert db_status == 200 and db_body["result"], "Falta conexión de BD en Superset"
        cls.database_id = int(db_body["result"][0]["id"])

    def test_dashboard_y_rls_aprovisionados_automaticamente(self) -> None:
        self.assertEqual(len(self.charts), 5)
        status, _, rls_body = self.admin.request("GET", "/api/v1/rowlevelsecurity/")
        self.assertEqual(status, 200)
        rules = {item["name"]: item for item in rls_body["result"]}
        for clinic_id in (1, 2, 3):
            rule_name = f"rls_clinica_{clinic_id}"
            self.assertIn(rule_name, rules)
            self.assertEqual(rules[rule_name]["clause"].strip(), f"id_clinica = {clinic_id}")
            table_names = {t["table_name"] for t in rules[rule_name]["tables"]}
            self.assertIn("v_citas", table_names)

    def test_aislamiento_en_consultas_dataset_y_graficos_por_clinica(self) -> None:
        s1, h1, b1 = _query_v_citas(self.clinica1, self.v_citas_id)
        self.assertEqual(s1, 200, f"clinica1 debe consultar v_citas: {b1}")
        rows1 = b1["result"][0]["data"]
        self.assertGreater(len(rows1), 0, "clinica1 debe recibir sus propias citas")
        self.assertEqual({row["id_clinica"] for row in rows1}, {1})
        self.assertEqual(h1.get("cache-control"), "no-store")

        s2, h2, b2 = _query_v_citas(self.clinica2, self.v_citas_id)
        self.assertEqual(s2, 200, f"clinica2 debe consultar v_citas: {b2}")
        rows2 = b2["result"][0]["data"]
        self.assertGreater(len(rows2), 0, "clinica2 debe recibir sus propias citas")
        self.assertEqual({row["id_clinica"] for row in rows2}, {2})
        self.assertEqual(h2.get("cache-control"), "no-store")

        # Verificar que las cuentas restringidas pueden abrir el dashboard y consultar
        # los 5 gráficos reales (4 indicadores sobre v_citas + última carga).
        dash_status, _, _ = self.clinica1.request("GET", "/api/v1/dashboard/medicitas-olap")
        self.assertEqual(dash_status, 200)
        for chart in self.charts:
            form_data = chart.get("form_data") or {}
            datasource = form_data.get("datasource", "")
            if "__" in datasource:
                ds_id = int(datasource.split("__", 1)[0])
            else:
                ds_id = (
                    self.v_ultima_carga_id
                    if "carga" in chart["slice_name"].lower()
                    else self.v_citas_id
                )
            query: dict[str, Any] = {"row_limit": 500}
            if form_data.get("metrics"):
                query["metrics"] = form_data["metrics"]
                groupby = form_data.get("groupby") or []
                if form_data.get("x_axis"):
                    groupby = [form_data["x_axis"], *groupby]
                if groupby:
                    query["columns"] = list(dict.fromkeys(groupby))
            elif form_data.get("all_columns"):
                query["columns"] = form_data["all_columns"]
            payload = {
                "datasource": {"id": ds_id, "type": "table"},
                "force": False,
                "queries": [query],
                "result_format": "json",
                "result_type": "full",
            }
            c_status, c_headers, c_body = self.clinica1.request(
                "POST", "/api/v1/chart/data", payload, include_csrf=True
            )
            self.assertEqual(
                c_status,
                200,
                f"clinica1 falló consultando gráfico {chart['slice_name']}: {c_body}",
            )
            self.assertEqual(c_headers.get("cache-control"), "no-store")
            self.assertGreater(len(c_body["result"][0]["data"]), 0)

        # Confirmar que los conteos de citas por clínica difieren y concilian con su RLS.
        total_c1 = sum(int(r["citas"]) for r in rows1)
        total_c2 = sum(int(r["citas"]) for r in rows2)
        self.assertGreater(total_c1, 0)
        self.assertGreater(total_c2, 0)
        self.assertNotEqual(rows1[0]["clinica"], rows2[0]["clinica"])

    def test_manipulacion_de_parametros_y_evasion_sql_no_filtra_otra_clinica(self) -> None:
        # 1) Intentar filtrar explícitamente id_clinica == 2 desde clinica1 -> 0 filas.
        status, _, body = _query_v_citas(
            self.clinica1,
            self.v_citas_id,
            filters=[{"col": "id_clinica", "op": "==", "val": 2}],
        )
        self.assertEqual(status, 200, f"Error inesperado en consulta manipulada: {body}")
        self.assertEqual(body["result"][0]["data"], [])

        # 2) Intentar pedir IN [1, 2, 3] desde clinica1 -> solo clínica 1.
        status, _, body = _query_v_citas(
            self.clinica1,
            self.v_citas_id,
            filters=[{"col": "id_clinica", "op": "IN", "val": [1, 2, 3]}],
        )
        self.assertEqual(status, 200)
        ids = {row["id_clinica"] for row in body["result"][0]["data"]}
        self.assertEqual(ids, {1})

        # 3) Intentar filtrar por el nombre de otra clínica -> 0 filas.
        status, _, body = _query_v_citas(
            self.clinica1,
            self.v_citas_id,
            filters=[{"col": "clinica", "op": "==", "val": "Clinica Heredia Norte"}],
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["result"][0]["data"], [])

        # 4) Intentar inyección lógica en extras.where -> RLS debe seguir restringiendo a 1.
        status, _, body = _query_v_citas(
            self.clinica1,
            self.v_citas_id,
            extras_where="1=1 OR id_clinica = 2",
        )
        self.assertEqual(status, 200)
        ids = {row["id_clinica"] for row in body["result"][0]["data"]}
        self.assertEqual(ids, {1})

    def test_respuestas_no_cacheadas_entre_clinicas(self) -> None:
        # Mismo payload consecutivo con clinica1 -> clinica2 -> clinica1.
        s1a, h1a, b1a = _query_v_citas(self.clinica1, self.v_citas_id)
        s2, h2, b2 = _query_v_citas(self.clinica2, self.v_citas_id)
        s1b, h1b, b1b = _query_v_citas(self.clinica1, self.v_citas_id)

        self.assertEqual((s1a, s2, s1b), (200, 200, 200))
        for headers in (h1a, h2, h1b):
            self.assertEqual(headers.get("cache-control"), "no-store")
        for body in (b1a, b2, b1b):
            self.assertFalse(body["result"][0].get("is_cached", False))
        self.assertEqual({r["id_clinica"] for r in b1a["result"][0]["data"]}, {1})
        self.assertEqual({r["id_clinica"] for r in b2["result"][0]["data"]}, {2})
        self.assertEqual({r["id_clinica"] for r in b1b["result"][0]["data"]}, {1})

    def test_cuenta_clinica_sin_sqllab_ni_edicion_de_datasets_rls_o_conexiones(self) -> None:
        # SQL Lab bloqueado (ni interfaz ni ejecución de SQL arbitrario sobre tablas base).
        sql_get, _, _ = self.clinica1.request("GET", "/api/v1/sqllab/")
        self.assertEqual(sql_get, 403, "clinica1 no debe tener acceso a SQL Lab")
        sql_status, _, _ = self.clinica1.request(
            "POST",
            "/api/v1/sqllab/execute/",
            {
                "database_id": self.database_id,
                "sql": "SELECT * FROM medicitas_olap.fact_cita LIMIT 5",
                "schema": "medicitas_olap",
                "client_id": "ca7-sqllab-check",
            },
            include_csrf=True,
        )
        self.assertEqual(sql_status, 403, "clinica1 no debe ejecutar consultas en SQL Lab")

        # Reglas RLS: ni listar ni crear ni modificar.
        rls_get, _, _ = self.clinica1.request("GET", "/api/v1/rowlevelsecurity/")
        self.assertEqual(rls_get, 403)
        rls_post, _, _ = self.clinica1.request(
            "POST",
            "/api/v1/rowlevelsecurity/",
            {
                "name": "rls_bypass",
                "filter_type": "Regular",
                "clause": "1=1",
                "tables": [self.v_citas_id],
                "roles": [],
            },
            include_csrf=True,
        )
        self.assertEqual(rls_post, 403)

        # Datasets: no puede editar ni crear datasets apuntando a tablas base.
        ds_put, _, _ = self.clinica1.request(
            "PUT",
            f"/api/v1/dataset/{self.v_citas_id}",
            {"description": "tampered"},
            include_csrf=True,
        )
        self.assertEqual(ds_put, 403)
        ds_post, _, _ = self.clinica1.request(
            "POST",
            "/api/v1/dataset/",
            {
                "database": self.database_id,
                "schema": "medicitas_olap",
                "table_name": "fact_cita",
            },
            include_csrf=True,
        )
        self.assertEqual(ds_post, 403)

        # Conexiones de BD: no puede listar ni crear.
        db_get, _, _ = self.clinica1.request("GET", "/api/v1/database/")
        self.assertEqual(db_get, 403)

        # Dashboards y gráficos: no puede modificarlos.
        dash_put, _, _ = self.clinica1.request(
            "PUT",
            f"/api/v1/dashboard/{self.dashboard_id}",
            {"dashboard_title": "Tampered"},
            include_csrf=True,
        )
        self.assertEqual(dash_put, 403)

    def test_aislamiento_de_acceso_a_otro_dashboard_restringido(self) -> None:
        # Usar el ID del rol Clinica_2 para crear un dashboard exclusivo suyo.
        self.assertIn("Clinica_2", self.dashboard_roles)
        role_c2_id = self.dashboard_roles["Clinica_2"]

        create_status, _, created = self.admin.request(
            "POST",
            "/api/v1/dashboard/",
            {
                "dashboard_title": "Privado Clinica 2 (Test CA7)",
                "slug": "privado-clinica-2-ca7",
                "published": True,
                "roles": [role_c2_id],
            },
            include_csrf=True,
        )
        self.assertEqual(create_status, 201, f"No se pudo crear dashboard privado: {created}")
        private_id = int(created["id"])
        try:
            # clinica2 sí puede verlo.
            c2_status, _, _ = self.clinica2.request("GET", f"/api/v1/dashboard/{private_id}")
            self.assertEqual(c2_status, 200)

            # clinica1 debe recibir 403 o 404 (acceso denegado por DASHBOARD_RBAC).
            c1_status, _, c1_body = self.clinica1.request("GET", f"/api/v1/dashboard/{private_id}")
            self.assertIn(
                c1_status,
                (403, 404),
                f"clinica1 no debe acceder al dashboard privado de Clinica_2: {c1_status} {c1_body}",
            )
        finally:
            self.admin.request("DELETE", f"/api/v1/dashboard/{private_id}", include_csrf=True)

    def test_aislamiento_tercera_clinica_y_conciliacion_contra_admin(self) -> None:
        s_adm, _, b_adm = _query_v_citas(self.admin, self.v_citas_id)
        self.assertEqual(s_adm, 200)
        by_admin = {int(r["id_clinica"]): int(r["citas"]) for r in b_adm["result"][0]["data"]}
        self.assertGreaterEqual(len(by_admin), 3)

        for clinic_id, client in ((1, self.clinica1), (2, self.clinica2), (3, self.clinica3)):
            status, headers, body = _query_v_citas(client, self.v_citas_id)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("cache-control"), "no-store")
            rows = body["result"][0]["data"]
            self.assertEqual({int(r["id_clinica"]) for r in rows}, {clinic_id})
            self.assertEqual(int(rows[0]["citas"]), by_admin[clinic_id])

    def test_valores_filtro_nativo_solo_exponen_clinica_propia(self) -> None:
        seen_names: set[str] = set()
        for client in (self.clinica1, self.clinica2, self.clinica3):
            status, headers, body = _query_v_citas(client, self.v_citas_id, columns=["clinica"])
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("cache-control"), "no-store")
            names = {r["clinica"] for r in body["result"][0]["data"]}
            self.assertEqual(len(names), 1, f"El filtro nativo no debe exponer otras clínicas: {names}")
            seen_names.update(names)
        self.assertEqual(len(seen_names), 3)

    def test_cuenta_clinica_no_puede_eliminar_dashboard_grafico_ni_dataset(self) -> None:
        first_chart_id = int(self.charts[0]["id"])
        for method, path, payload in (
            ("DELETE", f"/api/v1/dashboard/{self.dashboard_id}", None),
            ("DELETE", f"/api/v1/chart/{first_chart_id}", None),
            ("DELETE", f"/api/v1/dataset/{self.v_citas_id}", None),
            ("PUT", f"/api/v1/chart/{first_chart_id}", {"slice_name": "Tampered"}),
            (
                "POST",
                "/api/v1/chart/",
                {"slice_name": "NoAutorizado", "viz_type": "table", "datasource_id": self.v_citas_id, "datasource_type": "table"},
            ),
            (
                "POST",
                "/api/v1/database/",
                {"database_name": "evil", "sqlalchemy_uri": "sqlite://"},
            ),
        ):
            status, _, _ = self.clinica1.request(method, path, payload, include_csrf=True)
            self.assertEqual(
                status, 403, f"clinica1 no debe tener permiso para {method} {path} (HTTP {status})"
            )

    def test_cuatro_indicadores_devuelven_valores_validos_por_clinica(self) -> None:
        payload = {
            "datasource": {"id": self.v_citas_id, "type": "table"},
            "force": False,
            "queries": [
                {
                    "columns": ["id_clinica"],
                    "metrics": ["citas", "ausentismo_pct", "cancelacion_pct", "anticipacion_media"],
                    "row_limit": 10,
                }
            ],
            "result_format": "json",
            "result_type": "full",
        }
        for clinic_id, client in ((1, self.clinica1), (2, self.clinica2)):
            status, headers, body = client.request("POST", "/api/v1/chart/data", payload, include_csrf=True)
            self.assertEqual(status, 200)
            self.assertEqual(headers.get("cache-control"), "no-store")
            data = body["result"][0]["data"]
            self.assertEqual(len(data), 1)
            row = data[0]
            self.assertEqual(int(row["id_clinica"]), clinic_id)
            self.assertGreater(int(row["citas"]), 0)
            self.assertTrue(0.0 <= float(row["ausentismo_pct"]) <= 100.0)
            self.assertTrue(0.0 <= float(row["cancelacion_pct"]) <= 100.0)
            self.assertGreater(float(row["anticipacion_media"]), 0.0)

    def test_periodo_vacio_en_superset_devuelve_cero_filas_sin_error(self) -> None:
        status, headers, body = _query_v_citas(
            self.clinica1,
            self.v_citas_id,
            filters=[
                {"col": "fecha_atencion", "op": ">=", "val": "2030-01-01"},
                {"col": "fecha_atencion", "op": "<", "val": "2030-02-01"},
            ],
        )
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("cache-control"), "no-store")
        self.assertEqual(body["result"][0]["data"], [])

    def test_credenciales_invalidas_rechazadas_con_401(self) -> None:
        client = SupersetClient(SUPERSET_BASE_URL)
        status, _, _ = client.request(
            "POST",
            "/api/v1/security/login",
            {"username": "clinica1", "password": "wrong-password-123", "provider": "db"},
        )
        self.assertEqual(status, 401)


if __name__ == "__main__":
    unittest.main()
