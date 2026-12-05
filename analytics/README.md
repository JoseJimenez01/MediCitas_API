# MediCitas Analytics

Único directorio del stack analítico: extracción, orquestación, transformación,
datawarehouse y visualización. La guía completa está en [`docs/OLAP.md`](../docs/OLAP.md).

| Directorio | Contenido |
|---|---|
| `dags/` | DAGs montados en `/opt/airflow/dags` |
| `pipelines/` | Fases `extract/`, `transform/`, `load/` y `cli/`, con `config.py` compartido |
| `images/` | Dockerfiles de Airflow, Superset y extractor |
| `sql/` | Catálogo Hive y consultas de indicadores |
| `superset/` | Configuración de Superset y dashboard importable |
| `thrift/` | Gate de publicación y arranque del Thrift Server |
| `tests/` | Pruebas de extracción E2-1 a E2-3 |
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

La extracción y la publicación están implementadas. El DAG
`dags/olap_raw_to_curated.py` es el transformador heredado (`raw → curated`) y
todavía no conecta las fases; la integración se documenta en `docs/OLAP.md`.

Los datos en ejecución viven en volúmenes: `olap_data` (`/opt/medicitas/olap`),
`olap_publication` (`/opt/medicitas/control`), `airflow_home` y `superset_home`.
`metastore/` y `warehouse/` son montajes bind ignorados por Git.
