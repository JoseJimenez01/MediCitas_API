# Stack analítico: Spark + Hive Metastore + Superset + Airflow

Este documento describe la implementación del stack analítico, la compatibilidad entre
versiones y las decisiones que explican por qué **ya no existe** el contenedor
`analytics-postgres` y por qué los tres Dockerfiles propios viven ahora en
`analytics/images/` (Superset, Airflow y extractor).

---

## 1. Versiones y compatibilidad

| Componente | Versión | Imagen |
|---|---|---|
| Spark (master, worker y Thrift Server) | `3.5.10` | `apache/spark:3.5.10` |
| Hive Metastore | `3.1.3` | `apache/hive:3.1.3` (imagen oficial) |
| Superset | `4.1.1` | build local sobre `apache/superset:4.1.1` |
| Airflow | `3.4.0` | build local sobre `apache/airflow:3.4.0-python3.12` |
| PySpark en los DAGs | `3.5.10` | instalado en la imagen de Airflow |
| Provider Spark de Airflow | `5.3.2` | exige `pyspark>=3.5.2` y Airflow `>=2.10` |

Razón de esta combinación:

- Spark 3.5.x compila su cliente Hive contra **Hive 2.3.9** y usa los métodos Thrift
  antiguos (`get_table`, `get_table_objects_by_name`). Hive Metastore 3.1.3 los conserva;
  **Hive 4.x los eliminó** (HIVE-26537) y provoca `Invalid method name: 'get_table'`.
  Por eso no se usa Hive 4.
- Superset 4.1.1 usa el dialecto `hive://` de **PyHive** y habla con el Spark Thrift
  Server por HiveServer2. El motor de consultas es Spark, no Hive.
- Airflow 3.4.0 es la rama estable actual (la serie 2.x terminó su soporte en abril de
  2026). Se ejecuta con `airflow standalone`, que concentra scheduler, api-server,
  dag-processor y triggerer en **un solo contenedor**, como pedía el diseño.
- El provider `apache-airflow-providers-apache-spark` `6.3.4` exige `pyspark>=4.0` y
  `pyspark-client`; por eso se fija `5.3.2`, que es compatible con Spark 3.5.10.
- La API .NET 8 no consume Spark directamente ni depende de los servicios analíticos;
  no se agregó ODBC/JDBC ni paquetes NuGet.

Driver de Superset: `pyhive==0.7.0`, `thrift==0.20.0`, `pure-sasl==0.6.2` y
`thrift-sasl==0.4.3`. Cadena de conexión en Superset (importada automáticamente desde `tablero-superset.zip`):

```
hive://hive@spark-thrift-server:10000/medicitas_olap?auth=NONE
```

---

## 2. Servicios del compose

| Servicio / `container_name` | Función | Puerto host |
|---|---|---|
| `hive-metastore` | Catálogo Hive embebido (Derby) | solo interno (`9083`) |
| `spark-master` | Master Spark standalone | UI `${SPARK_MASTER_UI_PORT:-8082}` |
| `spark-worker` | Worker Spark standalone | solo interno |
| `spark-thrift-server` | Endpoint HiveServer2 de Spark SQL | `${SPARK_THRIFT_PORT:-10000}` |
| `superset` | UI y metadatos SQLite | `${SUPERSET_PORT:-8088}` |
| `airflow` | Orquestación y transformación PySpark | UI `${AIRFLOW_PORT:-8085}` |
| `olap-extractor` (perfil `olap`) | Extracción incremental del OLTP a `raw/` | solo `run` |
| `warehouse` (perfil `olap`) | Publicación y backfill del modelo dimensional | solo `run` |

La API depende únicamente de `bd`, `auth` y `redis`; cada servicio analítico gestiona
sus propias dependencias. El protocolo de publicación (journal `publishing.json` y
bloqueos `queries.lock`) está activo **por defecto**: el gate de Thrift y la
configuración de Superset que lo respeta están integrados en `docker-compose.yml`,
sin necesidad de un archivo overlay.

### Zona persistente compartida

El volumen `olap_data`, montado en `/opt/medicitas/olap`, es la **única zona de datos**
compartida por `olap-extractor`, Airflow, Spark y el metastore:

```text
/opt/medicitas/olap/
├── raw/<batch_id>/          # lotes COMPLETE de la extraccion (E2-3)
│   ├── citas.parquet
│   ├── clinicas.parquet
│   ├── servicios.parquet
│   ├── profesionales.parquet
│   └── _MANIFEST.json
├── state/                   # watermarks.json y extraction_log.jsonl
```

El DAG unificado `analytics/dags/medicitas_olap.py` encadena extracción, validación,
transformación PySpark (con deduplicación por `version`, cuarentena de rechazos en
`/opt/warehouse/rejects/<batch_id>/` con motivo y SCD tipo 2 en `dim_profesional`),
publicación atómica en el catálogo Hive y verificación de indicadores con registro
JSONL en `analytics/metrics/dag_runs.jsonl`. El flujo canónico se describe en
[`OLAP.md`](OLAP.md). El metastore mantiene su catálogo Derby en
`analytics/metastore/` y las tablas gestionadas de Hive siguen en
`analytics/warehouse/` (`/opt/warehouse`), montado también en Spark y Airflow.

Los metadatos de Superset viven en SQLite dentro del volumen `superset_home`, y los de
Airflow en SQLite dentro de `airflow_home`. Ninguno de los tres es la fuente de datos
de Superset: Superset solo consulta Spark SQL por el Thrift Server.

Variables en `.env` / `.env.example` (sin credenciales en el compose):
`TAG_SPARK`, `TAG_HIVE`, `TAG_SUPERSET`, `TAG_AIRFLOW`, `OLAP_DB_USER`,
`OLAP_DB_PASSWORD`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`,
`SUPERSET_CLINIC_PASSWORD`, `SUPERSET_CLINIC_IDS`, `SUPERSET_PORT`,
`SPARK_MASTER_UI_PORT`, `SPARK_THRIFT_PORT`, `AIRFLOW_PORT`,
`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` y `MEDICITAS_CONTROL`.

---

## 3. ¿Por qué se eliminó `analytics-postgres`?

El contenedor `analytics-postgres` existió para dar un backend PostgreSQL al metastore y
un metadata DB a Superset. Se eliminó por decisión del proyecto: la arquitectura OLAP
debía apoyarse en la **zona persistente compartida** (`olap_data`) y no en una segunda
base relacional. La reconfiguración quedó así:

| Antes | Ahora |
|---|---|
| Metastore sobre PostgreSQL 16 en `analytics-db` | Metastore con **Derby embebido** en `analytics/metastore/`, un único proceso accede por Thrift |
| Metadatos de Superset en base `superset` | SQLite en `superset_home/superset.db` |
| Contenedor `analytics-postgres`, volumen `analytics_postgres_data`, puerto `5433`, script `db/analytics-init` | Eliminados |
| `ANALYTICS_PG_*`, `HIVE_METASTORE_DB`, `SUPERSET_DB*` | Eliminados del `.env`, `.env.example` y del compose |

El driver JDBC de PostgreSQL 42.7.4 que se descargaba en el Dockerfile de Hive ya no
hace falta: Derby viene en la distribución de Hive, así que también se eliminó
`analytics/hive/Dockerfile.hive` y el metastore usa la imagen oficial.

> Consecuencia operativa: el catálogo Derby es de un solo escritor (el proceso metastore),
> lo cual es suficiente porque Spark y Superset hablan con él por Thrift. Los datos están
> en el volumen compartido, así que `docker compose down -v` borra `olap_data` (raw y
> curated) pero **no** borra los bind mounts `analytics/metastore` ni
> `analytics/warehouse`.

---

## 4. ¿Por qué un Dockerfile para Superset?

La imagen de **producción** `apache/superset:4.1.1` solo trae `/usr/bin/run-server.sh`:
no incluye `docker-init.sh` ni `docker-bootstrap.sh` (eso pertenece al target `dev`) y no
trae driver para Spark SQL. `analytics/images/superset/Dockerfile`:

- instala `pyhive`, `thrift`, `pure-sasl` y `thrift-sasl` (con `--no-deps` para no
  compilar la extensión C de `sasl`, que requiere `g++` y no está en la imagen);
- copia `superset-entrypoint.sh`, que corre `superset db upgrade`, crea el admin con
  `ADMIN_PASSWORD`, ejecuta `superset init`, importa automáticamente
  `tablero-superset.zip` y ejecuta `bootstrap_superset.py` (roles mínimos
  `Clinica_1`..`Clinica_6`, cuentas locales `clinica1`..`clinica6`, reglas RLS
  `id_clinica = <id>` y `DASHBOARD_RBAC`) antes de arrancar gunicorn.

Alternativa descartada: instalar los pip desde `command:` en el compose (reinstala en
cada arranque y depende de red).

---

## 5. ¿Por qué un Dockerfile para Airflow?

La imagen oficial `apache/airflow:3.4.0-python3.12` no trae Java ni el provider de Spark,
así que no puede ejecutar PySpark. `analytics/images/airflow/Dockerfile`:

- instala `openjdk-21-jre-headless` (Debian trixie, base de Airflow 3.4, ya no trae
  Java 17; Spark 3.5.1+ soporta Java 21);
- instala `apache-airflow-providers-apache-spark==5.3.2` y `pyspark==3.5.10`, mismos
  números que el clúster, para que `spark-submit` y los DAGs hablen con Spark 3.5;
- define un stage adicional `olap-tests` (con `pytest==8.3.5` y migración SQLite
  temporal) que permite correr las 159 pruebas OLAP unificadas mediante
  `docker build --target olap-tests` o `docker compose ... run olap-tests`;
- copia `airflow-entrypoint.sh`.

El entrypoint es necesario porque Airflow 3 usa **SimpleAuthManager**: el usuario se
define con `simple_auth_manager_users` (nombre y rol), pero la contraseña se lee de un
archivo JSON. El script escribe ese archivo desde `AIRFLOW_ADMIN_PASSWORD` del `.env` y
después ejecuta `airflow standalone`. Así no hay passwords hardcodeadas ni passwords
generadas al azar que haya que buscar en los logs.

Se usa `entrypoint:` en el compose (no `command:`) porque el entrypoint oficial siempre
antepone `airflow` al comando, lo que impediría ejecutar un script propio. El contenedor
corre como `root` porque el usuario por defecto de la imagen (`50000`) no puede crear
directorios dentro del volumen compartido `olap_data`, donde el DAG escribe `curated/`.

---

## 6. Arranque y verificación

No hay comandos nuevos:

```bash
docker compose up -d --build --remove-orphans
```

`--remove-orphans` retira el contenedor viejo `analytics-postgres` que ya no está en el
compose. En un clone nuevo, antes: `cp .env.example .env`.

Verificación usada al implementar:

- `docker compose ps`: todos los servicios `healthy`, sin `analytics-postgres`.
- `curl localhost:8080/health` y `/ready` → `200`; `localhost:8088/health` → `200`.
- `curl localhost:8085/api/v2/version` → `200` (Airflow).
- `docker compose logs airflow`: `airflow standalone` levanta api-server, scheduler,
  dag-processor y triggerer; el login es `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
- `docker compose exec airflow airflow dags list` incluye `medicitas_olap` (5 tareas,
  `max_active_runs=1`) y los dag runs terminan en `success`.
- Prueba end-to-end: `./scripts/olap-e2e.sh` aplica un histórico y un incremento, y
  deja una línea en `analytics/metrics/dag_runs.jsonl` con cantidades, tiempos e
  indicadores. Las suites sintéticas de `analytics/tests/unit` cubren deduplicación
  inter-ejecución, rechazos, zonas horarias y propagación de fallos.
- PyHive en Superset sigue conectando a `spark-thrift-server:10000` y `SHOW DATABASES`
  devuelve `default`: el metastore Derby atiende el catálogo compartido con Spark.
