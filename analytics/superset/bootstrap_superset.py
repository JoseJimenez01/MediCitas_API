"""Aprovisionamiento idempotente de seguridad y RLS en Apache Superset (E2-10 / E2-11).

Se ejecuta automáticamente en el arranque del contenedor ``superset`` después de
``superset init`` y ``superset import-dashboards``. Configura:

1. Un rol restringido de mínimo privilegio ``Clinica_<id>`` por cada clínica en
   ``SUPERSET_CLINIC_IDS`` (por defecto ``1,2,3,4,5,6``):
   - Lectura del dashboard ``medicitas-olap`` y sus gráficos.
   - Acceso exclusivamente a los datasets autorizados (``v_citas`` y ``v_ultima_carga``).
   - Sin SQL Lab, sin acceso a base de datos/tablas base y sin edición de datasets,
     reglas RLS, conexiones, gráficos ni dashboards.
2. Una cuenta local ``clinica<id>`` por clínica con contraseña suministrada por
   entorno (``SUPERSET_CLINIC_PASSWORD``) y rol único ``Clinica_<id>``.
3. Reglas Row-Level Security (RLS) ``rls_clinica_<id>`` con cláusula
   ``id_clinica = <id>`` aplicadas a TODOS los datasets expuestos que contengan la
   columna ``id_clinica``.
4. Asignación de los roles ``Clinica_<id>`` al dashboard ``medicitas-olap`` para
   operar junto con ``DASHBOARD_RBAC = True``.
"""

from __future__ import annotations

import json
import os
import sys

ALLOWED_DATASETS = ("v_citas", "v_ultima_carga")
DASHBOARD_SLUG = "medicitas-olap"
DIMENSION_LABELS = {
    "clinica": ("clinica_etiqueta", "Clínica"),
    "profesional": ("profesional_etiqueta", "Profesional"),
}

# Permisos de mínimo privilegio para consultar el dashboard y sus gráficos con filtros
# nativos. Quedan explícitamente excluidos SQL Lab, edición de datasets/RLS/conexiones/
# dashboards/charts y cualquier acceso a nivel de base de datos o tablas base.
CLINIC_BASE_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("can_dashboard", "Superset"),
    ("can_explore", "Superset"),
    ("can_explore_json", "Superset"),
    ("can_csv", "Superset"),
    ("can_slice", "Superset"),
    ("can_log", "Superset"),
    ("can_query", "Api"),
    ("can_query_form_data", "Api"),
    ("can_time_range", "Api"),
    ("can_read", "Dashboard"),
    ("can_drill", "Dashboard"),
    ("can_view_chart_as_table", "Dashboard"),
    ("can_read", "Chart"),
    ("can_read", "Dataset"),
    ("can_read", "DashboardFilterStateRestApi"),
    ("can_write", "DashboardFilterStateRestApi"),
    ("can_read", "DashboardPermalinkRestApi"),
    ("can_read", "ExploreFormDataRestApi"),
    ("can_get", "Datasource"),
    ("can_get", "MenuApi"),
    ("can_userinfo", "UserDBModelView"),
    ("can_read", "SecurityRestApi"),
    ("can_read", "AvailableDomains"),
    ("can_read", "Tag"),
    ("menu_access", "Home"),
    ("menu_access", "Dashboards"),
    ("menu_access", "Charts"),
)


def _parse_clinic_ids(raw: str) -> list[int]:
    ids: list[int] = []
    for token in raw.split(","):
        token = token.strip()
        if not token:
            continue
        clinic_id = int(token)
        if clinic_id <= 0:
            raise ValueError(f"ID de clínica inválido en SUPERSET_CLINIC_IDS: {clinic_id}")
        if clinic_id not in ids:
            ids.append(clinic_id)
    if not ids:
        raise ValueError("SUPERSET_CLINIC_IDS debe incluir al menos un ID de clínica")
    return ids


def _update_dimension_labels(dashboard, dataset) -> None:
    from superset.connectors.sqla.models import TableColumn

    names = {column.column_name for column in dataset.columns}
    for column, label in DIMENSION_LABELS.values():
        if column not in names:
            dataset.columns.append(
                TableColumn(
                    column_name=column,
                    verbose_name=label,
                    type="STRING",
                    groupby=True,
                    filterable=True,
                    is_active=True,
                )
            )

    for chart in dashboard.slices:
        if chart.datasource_type != "table" or chart.datasource_id != dataset.id:
            continue
        params = chart.params_dict
        groupby = params.get("groupby", [])
        renamed = [DIMENSION_LABELS.get(column, (column,))[0] for column in groupby]
        if renamed != groupby:
            params["groupby"] = renamed
            chart.params = json.dumps(params, ensure_ascii=False)
            chart.query_context = None


def bootstrap() -> None:
    clinic_password = os.environ.get("SUPERSET_CLINIC_PASSWORD")
    if not clinic_password:
        raise RuntimeError("Falta la variable de entorno SUPERSET_CLINIC_PASSWORD")
    clinic_ids = _parse_clinic_ids(os.environ.get("SUPERSET_CLINIC_IDS", "1,2,3,4,5,6"))

    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import RowLevelSecurityFilter, SqlaTable
        from superset.models.dashboard import Dashboard

        sm = app.appbuilder.sm

        datasets = db.session.query(SqlaTable).all()
        allowed_tables = [t for t in datasets if t.table_name in ALLOWED_DATASETS]
        if not allowed_tables:
            raise RuntimeError(
                "No se encontraron los datasets esperados en Superset. "
                "Verifica que tablero-superset.zip se haya importado antes."
            )

        # Garantizar que todos los datasets expuestos con columna id_clinica reciban RLS.
        rls_tables = [
            t
            for t in datasets
            if any(col.column_name == "id_clinica" for col in t.columns)
        ]
        if not rls_tables:
            raise RuntimeError(
                "Ningún dataset en Superset contiene la columna id_clinica para aplicar RLS."
            )

        # Resolver permisos base + datasource_access únicamente en los datasets autorizados.
        base_pvms = []
        for action_name, view_name in CLINIC_BASE_PERMISSIONS:
            pvm = sm.find_permission_view_menu(action_name, view_name)
            if pvm is not None:
                base_pvms.append(pvm)

        datasource_pvms = []
        for table in allowed_tables:
            perm_name = table.get_perm()
            pvm = sm.find_permission_view_menu("datasource_access", perm_name)
            if pvm is None:
                pvm = sm.add_permission_view_menu("datasource_access", perm_name)
            if pvm is not None:
                datasource_pvms.append(pvm)

        role_permissions = list(dict.fromkeys(base_pvms + datasource_pvms))

        clinic_roles = []
        for clinic_id in clinic_ids:
            role_name = f"Clinica_{clinic_id}"
            role = sm.find_role(role_name)
            if role is None:
                role = sm.add_role(role_name)
            # Reemplazo idempotente: asegura exactamente mínimo privilegio sin residuos.
            role.permissions = list(role_permissions)
            clinic_roles.append(role)

            username = f"clinica{clinic_id}"
            email = f"clinica{clinic_id}@medicitas.local"
            user = sm.find_user(username=username)
            if user is None:
                sm.add_user(
                    username=username,
                    first_name=f"Clinica {clinic_id}",
                    last_name="Analitica",
                    email=email,
                    role=role,
                    password=clinic_password,
                )
            else:
                user.roles = [role]
                user.active = True
                user.email = email
                sm.update_user(user)
                sm.reset_password(user.id, clinic_password)

            rls_name = f"rls_clinica_{clinic_id}"
            rls = (
                db.session.query(RowLevelSecurityFilter)
                .filter_by(name=rls_name)
                .one_or_none()
            )
            if rls is None:
                rls = RowLevelSecurityFilter(name=rls_name)
                db.session.add(rls)
            rls.description = (
                f"Aislamiento obligatorio por fila para Clínica {clinic_id} (E2-10)"
            )
            rls.filter_type = "Regular"
            rls.group_key = ""
            rls.clause = f"id_clinica = {clinic_id}"
            rls.roles = [role]
            rls.tables = list(rls_tables)

        dashboard = (
            db.session.query(Dashboard)
            .filter_by(slug=DASHBOARD_SLUG)
            .one_or_none()
        )
        if dashboard is None:
            raise RuntimeError(f"No se encontró el dashboard con slug '{DASHBOARD_SLUG}'")
        for dataset in {chart.datasource for chart in dashboard.slices}:
            if dataset is not None and dataset.table_name == "v_citas":
                _update_dimension_labels(dashboard, dataset)
        dashboard.published = True
        dashboard.roles = list(clinic_roles)

        db.session.commit()
        print(
            f"[bootstrap_superset] Provisionados {len(clinic_ids)} roles/usuarios de clínica "
            f"(clinica{clinic_ids[0]}..clinica{clinic_ids[-1]}), RLS en "
            f"{[t.table_name for t in rls_tables]} y RBAC en dashboard '{DASHBOARD_SLUG}'."
        )


if __name__ == "__main__":
    try:
        bootstrap()
    except Exception as exc:  # pragma: no cover - diagnóstico en arranque
        print(f"[bootstrap_superset] ERROR: {exc}", file=sys.stderr)
        raise
