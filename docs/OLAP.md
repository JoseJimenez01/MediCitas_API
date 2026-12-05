# Pipeline OLAP centralizado

Este documento es el punto de entrada del stack analítico de MediCitas. Toda la
lógica vive en un único directorio, `analytics/`, y todo el orquestador Docker está
en un único `docker-compose.yml`.

## 1. Estructura

```text
analytics/
├── dags/                  # DAGs de Airflow (olap_raw_to_curated.py, heredado)
├── pipelines/             # código compartido por CLI y DAG
│   ├── extractor_con_bloqueo.py   # envoltorio con pipeline.lock
│   ├── publication.py             # flock + escritura atómica de JSON
│   ├── warehouse.py               # modelo dimensional y publicación
│   ├── olap/extract/              # extractor, esquemas y watermarks
│   └── olap/tests/ → ../tests/    # suite E2-1..E2-3
├── sql/                   # catalogo.sql e indicadores.sql
├── images/                # Dockerfiles de Airflow, Superset y extractor
├── superset/              # superset_config.py y dashboards/
├── thrift/                # gate.py y start-thrift.sh
├── metastore/             # Derby del Hive Metastore (generado, ignorado por Git)
└── warehouse/             # Parquet gestionado por Hive (generado, ignorado por Git)
```

Las rutas de ejecución no cambiaron: `olap_data` se monta en `/opt/medicitas/olap`,
los datos gestionados en `/opt/warehouse` y el control de publicación en
`/opt/medicitas/control`.

## 2. Flujo de datos

```text
bd (OLTP)
  → v_olap_* (sin PII, cambio_seq)
  → olap-extractor → raw/<batch_id>/ + state/watermarks.json
  → [DAG: validación → transformación → publicación]   ← pendiente de cablear
  → medicitas_olap.{dim_*,fact_cita,v_citas}
  → spark-thrift-server → Superset
```

La extracción y la publicación funcionan hoy por CLI. El DAG existente
`analytics/dags/olap_raw_to_curated.py` genera `curated/` pero **no** encadena las
fases ni publica en el catálogo; queda como transformador heredado hasta que se
implemente el DAG unificado.

## 3. Compose único

`docker-compose.yml` contiene el stack completo:

- `spark-thrift-server` entra por `analytics/thrift/start-thrift.sh`: el backend
  escucha en `127.0.0.1:10001` y el gate expone `0.0.0.0:10000`, bloqueando
  consultas mientras exista `publishing.json`.
- `superset` usa `SUPERSET_CONFIG_PATH=/opt/medicitas/superset/superset_config.py`,
  que devuelve 503 a peticiones de datos durante la publicación.
- `olap_publication` es un volumen declarado en el compose base y se monta como
  `/opt/medicitas/control` en extractor, warehouse, Airflow, Thrift y Superset.
- `olap-extractor` y `warehouse` están tras el perfil `olap`. No hay archivos
  overlay: `compose.e2-07-09.yml` se eliminó después de integrar sus diferencias.
- La API depende solo de `bd`, `auth` y `redis`; un fallo analítico no la detiene.

## 4. Estado de implementación

| Etapa | Estado | Código |
|---|---|---|
| Extracción incremental y corte consistente | Implementada | `analytics/pipelines/olap/extract/extractor.py` |
| Validación de integridad del lote (SHA-256, esquema, conteos) | Implementada | `analytics/pipelines/olap/extract/state.py` |
| Transformación dimensional y reglas de negocio | Implementada como funciones | `analytics/pipelines/warehouse.py` |
| Publicación atómica y recuperación | Implementada | `analytics/pipelines/warehouse.py`, `publication.py` |
| Orquestación extract → validate → transform → publish → verify | **Pendiente** | `analytics/dags/` |
| Dashboard y fórmulas | Implementados | `analytics/superset/dashboards/`, `analytics/sql/indicadores.sql` |

## 5. Comandos

```sh
cp .env.example .env
docker compose up -d --build

# Extracción inicial / incremental y publicación manual
docker compose --profile olap run --build --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose --profile olap run --rm warehouse --recover

# Dashboard y consultas de indicadores
docker compose exec -T superset superset import-dashboards \
  -p /opt/medicitas/superset/dashboards/tablero-superset.zip -u admin
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline \
  -u jdbc:hive2://localhost:10000/medicitas_olap -n hive \
  --hivevar clinica=1 --hivevar desde=2026-10-01 --hivevar hasta=2026-11-01 \
  -f /opt/medicitas/sql/indicadores.sql
```

Decisiones ya tomadas para la siguiente iteración: unificar solo `analytics/`,
llamar a la extracción desde el DAG y no conservar el compose eliminado.

## 6. Referencias

- [Extracción y esquemas](EXTRACCION_OLAP.md)
- [Warehouse, indicadores y recuperación](WAREHOUSE_OLAP.md)
- [Decisiones del stack](ANALITICA.md)
- [Estructura general del repositorio](../README.md#4-estructura-del-repositorio)
