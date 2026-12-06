# Pipeline OLAP centralizado

Este documento es el punto de entrada del stack analítico de MediCitas. Toda la
lógica vive en un único directorio, `analytics/`, y todo el orquestador Docker está
en un único `docker-compose.yml`.

## 1. Estructura

```text
analytics/
├── dags/                  # DAG unificado medicitas_olap.py
├── pipelines/             # fases del pipeline (config.py y require compartidos)
│   ├── extract/           # extractor, esquemas, estado y CLI con pipeline.lock
│   ├── validate/          # validación de manifiestos y ventana sin Spark
│   ├── transform/         # modelo dimensional, generación Parquet y cuarentena
│   ├── load/              # publicación atómica, journal, bloqueos
│   └── cli/               # entrypoint de publicación manual y recuperación
├── sql/                   # catalogo.sql e indicadores.sql
├── images/                # Dockerfiles de Airflow, Superset y extractor
├── superset/              # superset_config.py y dashboards/
├── thrift/                # gate.py y start-thrift.sh
├── metrics/               # métricas de ejecuciones del DAG (dag_runs.jsonl)
├── tests/                 # pruebas unitarias y de integración OLAP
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
  → DAG medicitas_olap: extraer → validar → transformar_spark → cargar → verificar
  → raw/<batch_id>/ + state/watermarks.json + warehouse/rejects/
  → medicitas_olap.{dim_*,fact_cita,v_citas,v_ultima_carga}
  → spark-thrift-server (gate.py) → Superset
```

El DAG `analytics/dags/medicitas_olap.py` encadena todas las fases (con `max_active_runs=1`, reintentos y parámetros para reprocesamiento) y también se conservan los CLIs `olap-extractor` y `warehouse` tras el perfil `olap` para ejecución manual, backfill y recuperación (`--recover`).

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
| Extracción incremental y corte consistente | Implementada | `analytics/pipelines/extract/extractor.py` |
| Validación de integridad del lote (SHA-256, esquema, conteos) | Implementada | `analytics/pipelines/extract/state.py` |
| Transformación dimensional y SCD tipo 2 (`dim_profesional`) | Implementada | `analytics/pipelines/transform/model.py` |
| Publicación atómica y recuperación | Implementada | `analytics/pipelines/load/publish.py`, `load/publication.py` |
| Orquestación extract → validate → transform → publish → verify | Implementada | `analytics/dags/medicitas_olap.py` |
| Dashboard, fórmulas, roles por clínica y RLS automatizados | Implementados | `analytics/superset/dashboards/`, `analytics/superset/bootstrap_superset.py`, `analytics/sql/indicadores.sql` |

## 5. Comandos

```sh
cp .env.example .env
docker compose up -d --build

# Extracción inicial / incremental y publicación manual
docker compose --profile olap run --build --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose --profile olap run --rm warehouse --recover

# Verificación de aislamiento en Superset (CA7) y consultas de indicadores
docker compose exec -T \
  -e SUPERSET_BASE_URL=http://superset:8088 \
  -e SUPERSET_ADMIN_PASSWORD=admin \
  -e SUPERSET_CLINIC_PASSWORD=MediCitasOlap123! \
  airflow python /opt/medicitas/tests/test_superset_isolation_ca7.py -v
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
- [Informe de optimización medida (E2-12)](RENDIMIENTO_OLAP.md)
- [Decisiones del stack](ANALITICA.md)
- [Estructura general del repositorio](../README.md#4-estructura-del-repositorio)
