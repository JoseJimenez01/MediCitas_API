# Pipeline OLAP centralizado

Este documento es el punto de entrada del stack analítico de MediCitas. Toda la
lógica vive en un único directorio, `analytics/`, y todo el orquestador Docker está
en un único `docker-compose.yml`.

## 1. Estructura

```text
analytics/
├── dags/medicitas_olap.py     # DAG de extracción, validación, transformación, carga y verificación
├── pipelines/                 # fases del pipeline (config.py y require compartidos)
│   ├── extract/               # extractor, esquemas, estado y CLI con pipeline.lock
│   ├── validate/              # manifiesto, ventana, huecos e idempotencia (sin Spark)
│   ├── transform/             # modelo dimensional, rechazos y generación Parquet
│   ├── load/                  # publicación, journal, bloqueos
│   ├── cli/                   # entrypoint manual de publicación
│   ├── observability.py       # registro JSONL de ejecuciones
│   └── spark.py               # sesión Spark compartida por el DAG
├── sql/                       # catalogo.sql e indicadores.sql
├── images/                    # Dockerfiles de Airflow, Superset y extractor
├── superset/                  # superset_config.py y dashboards/
├── thrift/                    # gate.py y start-thrift.sh
├── metrics/                   # dag_runs.jsonl (montado en /opt/medicitas/metrics)
├── metastore/                 # Derby del Hive Metastore (generado, ignorado por Git)
├── tests/                     # pruebas unitarias y sintéticas del pipeline
└── warehouse/                 # Parquet gestionado por Hive y rechazos (generado)
```

Las rutas de ejecución no cambiaron: `olap_data` se monta en `/opt/medicitas/olap`,
los datos gestionados en `/opt/warehouse` y el control de publicación en
`/opt/medicitas/control`.

## 2. Flujo de datos

```text
bd (OLTP)
  → v_olap_* (sin PII, cambio_seq)
  → olap-extractor → raw/<batch_id>/ + state/watermarks.json
  → DAG medicitas_olap:
       extraer → validar → transformar_spark → cargar → verificar
  → medicitas_olap.{dim_*,fact_cita,v_citas}
  → spark-thrift-server → Superset
  → analytics/metrics/dag_runs.jsonl
```

El DAG admite programación `@hourly` y disparo manual con `--conf` (`batch_id`,
`modo`, `periodo_desde`, `periodo_hasta`). Con `batch_id` se reprocesa un lote sin
editar código. `max_active_runs=1` evita ejecuciones solapadas.

## 3. Compose único

`docker-compose.yml` contiene el stack completo:

- `spark-thrift-server` entra por `analytics/thrift/start-thrift.sh`: el backend
  escucha en `127.0.0.1:10001` y el gate expone `0.0.0.0:10000`, bloqueando
  consultas mientras exista `publishing.json`.
- `superset` usa `SUPERSET_CONFIG_PATH=/opt/medicitas/superset/superset_config.py`,
  que devuelve 503 a peticiones de datos durante la publicación.
- `olap_publication` se monta como `/opt/medicitas/control`; `analytics/metrics`
  como `/opt/medicitas/metrics` y `analytics/warehouse` como `/opt/warehouse`.
- `olap-extractor` y `warehouse` están tras el perfil `olap` para backfill manual.
- La API depende solo de `bd`, `auth` y `redis`; un fallo analítico no la detiene.

## 4. Estado de implementación

| Etapa | Estado | Código |
|---|---|---|
| Extracción incremental y corte consistente (E2-1 a E2-3) | Implementada | `analytics/pipelines/extract/` |
| Carga histórica e incremental, huecos y obsoletos (E2-4) | Implementada | `transform/generation.py`, `load/publish.py` |
| Transformación PySpark, rechazos y métricas (E2-5) | Implementada | `transform/model.py`, `transform/rejects.py` |
| Orquestación y reproceso (E2-6) | Implementada | `analytics/dags/medicitas_olap.py` |
| Validación pura y escritor único de estado | Implementada | `pipelines/validate/`, `extract/state.py` |
| Publicación atómica y recuperación | Implementada | `load/publish.py`, `load/publication.py` |
| Dashboard y fórmulas | Implementados | `analytics/superset/dashboards/`, `analytics/sql/indicadores.sql` |

## 5. Comandos

```sh
cp .env.example .env
docker compose up -d --build

# CLI manual (backfill o recuperación)
docker compose --profile olap run --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose --profile olap run --rm warehouse --recover

# DAG: histórico, incremento y reproceso por periodo
docker compose exec -T airflow airflow dags test medicitas_olap 2026-12-05T00:00:00 \
  --conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'

# Recorrido completo (advierte: modifica el OLTP de prueba)
./scripts/olap-e2e.sh

# Rechazos y métricas
docker compose exec -T airflow ls -R /opt/warehouse/rejects
tail -n 5 analytics/metrics/dag_runs.jsonl
```

## 6. Pruebas

Las suites viven en `analytics/tests/` y se ejecutan en la imagen que corresponde:

```sh
# pytest (imagen del extractor): validación y observabilidad
docker compose --profile olap run --rm --entrypoint pytest olap-extractor -q tests/unit

# unittest con Spark local (imagen de Airflow)
docker compose run --rm --no-deps --entrypoint python airflow \
  -m unittest discover -s /opt/medicitas/tests/unit -p 'test_olap_e2_4_e2_5.py'
docker compose run --rm --no-deps --entrypoint python airflow \
  -m unittest discover -s /opt/medicitas/tests/unit -p 'test_dag.py'
```

La matriz requisito–prueba está en [`docs/PRUEBAS.md`](PRUEBAS.md#4-etapa-olap-e2-1-a-e2-10).

## 7. Referencias

- [Extracción y esquemas](EXTRACCION_OLAP.md)
- [Warehouse, indicadores y recuperación](WAREHOUSE_OLAP.md)
- [Decisiones del stack](ANALITICA.md)
- [Estructura general del repositorio](../README.md#4-estructura-del-repositorio)
