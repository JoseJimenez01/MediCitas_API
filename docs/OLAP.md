# Pipeline OLAP centralizado

Este documento es el punto de entrada del stack analítico de MediCitas. Toda la
lógica vive en un único directorio, `analytics/`, y todo el orquestador Docker está
en un único `docker-compose.yml`.

## 1. Estructura

```text
analytics/
├── dags/medicitas_olap.py     # DAG de extracción, validación, transformación, carga y verificación
├── pipelines/                 # fases del pipeline (config.py y require compartidos)
│   ├── extract/               # extractor, esquemas Arrow sin PII, estado y CLI con pipeline.lock
│   ├── validate/              # manifiesto, ventana, huecos e idempotencia (sin Spark)
│   ├── transform/             # modelo dimensional, SCD tipo 2 (dim_profesional), rechazos y Parquet
│   ├── load/                  # publicación atómica, journal y bloqueos (queries.lock)
│   ├── cli/                   # entrypoint manual de publicación y recuperación (--recover)
│   ├── observability.py       # registro JSONL de ejecuciones
│   └── spark.py               # sesión Spark compartida por el DAG
├── benchmark/                 # generador sintético reproducible y benchmark E2-12 (R6)
├── sql/                       # catalogo.sql (SCD2) e indicadores.sql (con poda por mes_atencion)
├── images/                    # Dockerfiles de Airflow (con target olap-tests), Superset y extractor
├── superset/                  # superset_config.py, bootstrap_superset.py (roles/RLS) y dashboards/
├── thrift/                    # gate.py y start-thrift.sh
├── metrics/                   # dag_runs.jsonl (montado en /opt/medicitas/metrics)
├── metastore/                 # Derby del Hive Metastore (generado, ignorado por Git)
├── tests/                     # 159 pruebas OLAP (extracción, Spark, DAG, SCD2, control, benchmark y CA7)
└── warehouse/                 # Parquet gestionado por Hive y rechazos (generado, ignorado por Git)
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
  → medicitas_olap.{dim_clinica,dim_profesional (SCD2),dim_servicio,dim_fecha,fact_cita,v_citas,v_ultima_carga}
  → spark-thrift-server (gate.py) → Superset (roles Clinica_1..6 + RLS + DASHBOARD_RBAC)
  → analytics/metrics/dag_runs.jsonl
```

El DAG `analytics/dags/medicitas_olap.py` admite programación `@hourly` y disparo manual
con `--conf` (`batch_id`, `modo`, `periodo_desde`, `periodo_hasta`), con `max_active_runs=1`
y reintentos (`retries=2`). Con `batch_id` se reprocesa un lote sin editar código. Los CLIs
`olap-extractor` y `warehouse` bajo el perfil `olap` siguen disponibles para operación
manual, backfill y recuperación (`--recover`).

## 3. Compose único

`docker-compose.yml` contiene el stack completo:

- `spark-thrift-server` entra por `analytics/thrift/start-thrift.sh`: el backend
  escucha en `127.0.0.1:10001` y el gate expone `0.0.0.0:10000`, bloqueando
  consultas mientras exista `publishing.json`.
- `superset` usa `SUPERSET_CONFIG_PATH=/opt/medicitas/superset/superset_config.py`
  (`NullCache`, `DASHBOARD_RBAC=True`, `Cache-Control: no-store` y HTTP 503 durante
  la publicación) y aprovisiona automáticamente el dashboard, roles `Clinica_1`..`Clinica_6`
  y reglas RLS mediante `bootstrap_superset.py`.
- `olap_publication` se monta como `/opt/medicitas/control`; `analytics/metrics`
  como `/opt/medicitas/metrics`, `analytics/benchmark` como `/opt/medicitas/benchmark`
  y `analytics/warehouse` como `/opt/warehouse`.
- `olap-extractor` y `warehouse` están tras el perfil `olap`; `tests` y `olap-tests`
  están tras el perfil `tests` en `docker-compose.tests.yml`.
- La API depende solo de `bd`, `auth` y `redis`; un fallo analítico no la detiene.

## 4. Estado de implementación

| Etapa | Estado | Código |
|---|---|---|
| Extracción incremental y corte consistente (`E2-1`–`E2-3`) | Implementada | `analytics/pipelines/extract/` |
| Validación pura de manifiestos y escritor único de estado (`E2-3`–`E2-4`) | Implementada | `analytics/pipelines/validate/`, `extract/state.py` |
| Transformación PySpark, cuarentena y SCD tipo 2 en `dim_profesional` (`E2-5`, `R7`) | Implementada | `analytics/pipelines/transform/model.py`, `rejects.py`, `generation.py` |
| Orquestación, reproceso y métricas JSONL (`E2-6`) | Implementada | `analytics/dags/medicitas_olap.py`, `observability.py` |
| Publicación atómica, bloqueos y recuperación (`E2-7`–`E2-8`) | Implementada | `analytics/pipelines/load/publish.py`, `publication.py` |
| Dashboard, fórmulas, roles por clínica y RLS automatizados (`E2-9`–`E2-11`) | Implementados | `analytics/superset/dashboards/`, `analytics/superset/bootstrap_superset.py`, `analytics/sql/indicadores.sql` |
| Generador reproducible y benchmark de optimización (`E2-12`, `R6`) | Implementados | `analytics/benchmark/generate_dataset.py`, `run_benchmark.py`, `docs/RENDIMIENTO_OLAP.md` |

## 5. Comandos

```sh
cp .env.example .env
docker compose up -d --build

# DAG: histórico, incremento y reproceso por periodo
docker compose exec -T airflow airflow dags test medicitas_olap
docker compose exec -T airflow airflow dags test medicitas_olap 2026-12-05T00:00:00 \
  --conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'

# CLI manual (backfill o recuperación)
docker compose --profile olap run --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose --profile olap run --rm warehouse --recover

# Recorrido operativo completo (advierte: modifica el OLTP de prueba)
./scripts/olap-e2e.sh

# Consultas de indicadores vía Spark Thrift Server (Beeline)
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline \
  -u jdbc:hive2://localhost:10000/medicitas_olap -n hive \
  --hivevar clinica=1 --hivevar desde=2026-10-01 --hivevar hasta=2026-11-01 \
  -f /opt/medicitas/sql/indicadores.sql

# Benchmark reproducible E2-12 (600 000 citas, semilla 20261205, 5 corridas alternadas)
docker compose exec -T airflow python -m benchmark.run_benchmark \
  --rows 600000 --seed 20261205 --clinics 4 --months 12 --runs 5 --warmup 2 \
  --output-json /opt/medicitas/benchmark/results_e2_12.json \
  --output-md /opt/medicitas/benchmark/RENDIMIENTO_OLAP.md

# Rechazos y métricas
docker compose exec -T airflow ls -R /opt/warehouse/rejects
tail -n 5 analytics/metrics/dag_runs.jsonl

# Persistencia tras reinicio (CA1)
./scripts/verify-persistence.sh
```

## 6. Pruebas (**192 pruebas automatizadas**: 33 Etapa 1 + 159 Etapa 2)

```sh
# Suite completa unificada (33 Etapa 1 + 159 Etapa 2)
./scripts/test.sh

# Solo las 159 pruebas OLAP en un único pytest (imagen autocontenida estilo Etapa 1)
docker build -f analytics/images/airflow/Dockerfile --target olap-tests -t medicitas-olap-tests . \
  && docker run --rm --network host medicitas-olap-tests

# O vía Compose:
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm olap-tests
```

La matriz requisito–prueba–evidencia completa está en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md) y [`docs/PRUEBAS.md`](PRUEBAS.md).

## 7. Referencias

- [Informe detallado del DAG](DAG_OLAP.md)
- [Extracción y esquemas](EXTRACCION_OLAP.md)
- [Warehouse, SCD tipo 2, Superset y recuperación](WAREHOUSE_OLAP.md)
- [Informe de optimización medida (E2-12)](RENDIMIENTO_OLAP.md)
- [Trazabilidad de pruebas y conjunto de control](INFORME_PRUEBAS.md)
- [Decisiones del stack](ANALITICA.md)
- [Estructura general del repositorio](../README.md#4-estructura-del-repositorio)
