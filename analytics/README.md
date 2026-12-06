# MediCitas Analytics

Único directorio del stack analítico: extracción, orquestación, transformación,
datawarehouse y visualización. La guía completa está en [`docs/OLAP.md`](../docs/OLAP.md).

| Directorio | Contenido |
|---|---|
| `dags/` | DAGs montados en `/opt/airflow/dags` |
| `pipelines/` | Fases `extract/`, `validate/`, `transform/`, `load/` y `cli/`, más `config.py`, `observability.py` y `spark.py` |
| `images/` | Dockerfiles de Airflow, Superset y extractor |
| `sql/` | Catálogo Hive y consultas de indicadores |
| `superset/` | Configuración de Superset y dashboard importable |
| `thrift/` | Gate de publicación y arranque del Thrift Server |
| `metrics/` | `dag_runs.jsonl` con cantidades, tiempos e indicadores por ejecución |
| `tests/` | Pruebas E2-1 a E2-6 (extracción, transformación y DAG) |
| `metastore/` | Catálogo Derby generado (no versionar) |
| `warehouse/` | Parquet gestionado por Hive (no versionar) |

## Arranque

```sh
cp .env.example .env
docker compose up -d --build
```

Los servicios de extracción y publicación están tras el perfil `olap`:

```sh
docker compose --profile olap run --rm olap-extractor --mode incremental
docker compose --profile olap run --rm warehouse --batch <batch_id>
```

## Estado

El DAG `dags/medicitas_olap.py` conecta extracción, validación, transformación Spark,
carga y verificación, con reintentos, reproceso por `conf` y métricas en `metrics/`.
La CLI con `--profile olap` sigue disponible para backfill y `--recover`.
El detalle está en [`docs/OLAP.md`](../docs/OLAP.md).

Los datos en ejecución viven en volúmenes: `olap_data` (`/opt/medicitas/olap`),
`olap_publication` (`/opt/medicitas/control`), `airflow_home` y `superset_home`.
`metastore/` y `warehouse/` son montajes bind ignorados por Git.
