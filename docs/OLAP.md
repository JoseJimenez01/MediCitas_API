# Pipeline OLAP — documentación técnica (Etapa 2)

Documento canónico del stack analítico de MediCitas. Toda la lógica vive en un único directorio, `analytics/`, y todo el orquestador Docker está en un único `docker-compose.yml`. Aquí se concentran arquitectura, contratos de datos, operación, decisiones de diseño y optimización medida, sin repetir la matriz de pruebas, que está en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md).

## Índice

1. [Propósito y alcance](#1-propósito-y-alcance)
2. [Arquitectura y flujo de datos](#2-arquitectura-y-flujo-de-datos)
3. [Versiones y servicios](#3-versiones-y-servicios)
4. [Configuración y volúmenes compartidos](#4-configuración-y-volúmenes-compartidos)
5. [Estructura de código](#5-estructura-de-código)
6. [Origen e ingesta confiable E2-1 a E2-3](#6-origen-e-ingesta-confiable-e2-1-a-e2-3)
7. [Carga histórica e incremental E2-4](#7-carga-histórica-e-incremental-e2-4)
8. [Transformación PySpark E2-5](#8-transformación-pyspark-e2-5)
9. [DAG de Airflow E2-6](#9-dag-de-airflow-e2-6)
10. [Modelo dimensional y SCD tipo 2 E2-7 y R7](#10-modelo-dimensional-y-scd-tipo-2-e2-7-y-r7)
11. [Idempotencia, publicación y recuperación E2-8](#11-idempotencia-publicación-y-recuperación-e2-8)
12. [Indicadores y dashboard E2-9](#12-indicadores-y-dashboard-e2-9)
13. [Privacidad y aislamiento E2-10](#13-privacidad-y-aislamiento-e2-10)
14. [Ejecución local y reproducibilidad E2-11](#14-ejecución-local-y-reproducibilidad-e2-11)
15. [Optimización medida E2-12 y R6](#15-optimización-medida-e2-12-y-r6)
16. [Pruebas](#16-pruebas)
17. [Operación y solución de problemas](#17-operación-y-solución-de-problemas)
18. [Decisiones de diseño y referencias](#18-decisiones-de-diseño-y-referencias)

---

## 1. Propósito y alcance

El pipeline transforma los datos transaccionales de la API (`bd`, PostgreSQL) en un modelo dimensional consultable por Spark SQL y Apache Superset. La extracción, validación, transformación, publicación y verificación están cableadas en un único DAG de Airflow. La ruta manual con CLI (`--profile olap`) sigue disponible para backfill y recuperación, pero no es la ruta normal.

**Incluido en este documento:** arquitectura y flujo, versiones y servicios, contratos de lotes y esquemas, transformación PySpark, orquestación, modelo dimensional, SCD tipo 2, publicación, indicadores, aislamiento, ejecución, optimización medida, operación y decisiones de diseño.

**No incluido:** contrato de rutas HTTP, diseño OLTP y RLS del servicio (en [`README.md`](../README.md) y [`docs/DISENO.md`](DISENO.md)); configuración general y decisiones de contenerización de la API (en [`docs/CONFIGURACION_Y_DESISIONES.md`](CONFIGURACION_Y_DESISIONES.md)); comandos generales de arranque/verificación de la Etapa 1 (en [`docs/COMANDOS.md`](COMANDOS.md)); y la matriz requisito–prueba–evidencia (en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md)).

---

## 2. Arquitectura y flujo de datos

```text
OLTP PostgreSQL (bd)
  └─ vistas sin PII + cambio_seq ──> olap-extractor ──> olap_data/raw/<batch>/
                                                     └─> state/watermarks.json
                                           │ (DAG medicitas_olap)
                                           ▼
                              Spark: validación y transformación
                                           ▼
                     publicación atómica (publishing.json + queries.lock)
                                           ▼
                        Spark SQL / Hive (medicitas_olap) ──> Superset
```

```text
bd (OLTP)
  → v_olap_* (sin PII, cambio_seq)
  → DAG medicitas_olap: extraer → validar → transformar_spark → cargar → verificar
  → raw/<batch_id>/ + state/watermarks.json + warehouse/rejects/
  → medicitas_olap.{dim_clinica,dim_profesional (SCD2),dim_servicio,dim_fecha,fact_cita,v_citas,v_ultima_carga}
  → spark-thrift-server (gate.py) → Superset (roles Clinica_1..6 + RLS + DASHBOARD_RBAC)
  → analytics/metrics/dag_runs.jsonl
```

El DAG `analytics/dags/medicitas_olap.py` admite programación `@hourly` y disparo manual con `--conf` (`batch_id`, `modo`, `periodo_desde`, `periodo_hasta`), con `max_active_runs=1` y reintentos (`retries=2`). Con `batch_id` se reprocesa un lote sin editar código. Los CLIs `olap-extractor` y `warehouse` bajo el perfil `olap` siguen disponibles para operación manual, backfill y recuperación (`--recover`).

El dibujo editable de la arquitectura está en [`diagramas/etapa2-arquitectura.excalidraw`](../diagramas/etapa2-arquitectura.excalidraw).

---

## 3. Versiones y servicios

| Componente | Versión | Imagen |
|---|---|---|
| Spark (master, worker y Thrift Server) | `3.5.10` | `apache/spark:3.5.10` |
| Hive Metastore | `3.1.3` | `apache/hive:3.1.3` (imagen oficial) |
| Superset | `4.1.1` | build local sobre `apache/superset:4.1.1` |
| Airflow | `3.4.0` | build local sobre `apache/airflow:3.4.0-python3.12` |
| PySpark en los DAGs | `3.5.10` | instalado en la imagen de Airflow |
| Provider Spark de Airflow | `5.3.2` | exige `pyspark>=3.5.2` y Airflow `>=2.10` |

Razón de esta combinación:

- Spark 3.5.x compila su cliente Hive contra **Hive 2.3.9** y usa los métodos Thrift antiguos (`get_table`, `get_table_objects_by_name`). Hive Metastore 3.1.3 los conserva; **Hive 4.x los eliminó** (HIVE-26537) y provoca `Invalid method name: 'get_table'`. Por eso no se usa Hive 4.
- Superset 4.1.1 usa el dialecto `hive://` de **PyHive** y habla con el Spark Thrift Server por HiveServer2. El motor de consultas es Spark, no Hive.
- Airflow 3.4.0 es la rama estable actual (la serie 2.x terminó su soporte en abril de 2026). Se ejecuta con `airflow standalone`, que concentra scheduler, api-server, dag-processor y triggerer en **un solo contenedor**, como pedía el diseño.
- El provider `apache-airflow-providers-apache-spark` `6.3.4` exige `pyspark>=4.0` y `pyspark-client`; por eso se fija `5.3.2`, que es compatible con Spark 3.5.10.
- La API .NET 8 no consume Spark directamente ni depende de los servicios analíticos; no se agregó ODBC/JDBC ni paquetes NuGet.

Driver de Superset: `pyhive==0.7.0`, `thrift==0.20.0`, `pure-sasl==0.6.2` y `thrift-sasl==0.4.3`. Cadena de conexión en Superset (importada automáticamente desde `tablero-superset.zip`):

```text
hive://hive@spark-thrift-server:10000/medicitas_olap?auth=NONE
```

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

El protocolo de publicación (journal `publishing.json` y bloqueos `queries.lock`) está activo **por defecto**: el gate de Thrift y la configuración de Superset que lo respeta están integrados en `docker-compose.yml`, sin necesidad de un archivo overlay. `tests` y `olap-tests` están tras el perfil `tests` en `docker-compose.tests.yml`.

---

## 4. Configuración y volúmenes compartidos

La imagen y el código **no contienen secretos**: todo se inyecta por entorno usando `.env.example` como plantilla; el `.env` real está en `.gitignore`. Variables propias del stack analítico:

| Variable | Descripción | Ejemplo |
|---|---|---|
| `OLAP_DB_USER` / `OLAP_DB_PASSWORD` | Cuenta OLAP de mínimo privilegio (solo 4 vistas sin PII) | `medicitas_olap` / `medicitas-olap-local-pass` |
| `TAG_SPARK` / `TAG_HIVE` / `TAG_SUPERSET` / `TAG_AIRFLOW` | Versiones compatibles del stack analítico | `3.5.10` / `3.1.3` / `4.1.1` / `3.4.0` |
| `SUPERSET_SECRET_KEY` / `SUPERSET_ADMIN_PASSWORD` / `SUPERSET_PORT` | Firma de sesiones, admin de Superset y puerto HTTP | — / `admin` / `8088` |
| `SUPERSET_CLINIC_PASSWORD` / `SUPERSET_CLINIC_IDS` | Contraseña e IDs de las cuentas restringidas por clínica (`clinica1`..`clinica6`) | `MediCitasOlap123!` / `1,2,3,4,5,6` |
| `SUPERSET_BOOTSTRAP_RETRIES` / `SUPERSET_BOOTSTRAP_RETRY_DELAY_SECONDS` | Reintentos del bootstrap en segundo plano mientras el esquema `medicitas_olap` aún no existe (`0` = sin límite) | `0` / `5` |
| `SPARK_MASTER_UI_PORT` / `SPARK_THRIFT_PORT` | UI de Spark y puerto HiveServer2 del Thrift Server | `8082` / `10000` |
| `AIRFLOW_PORT` / `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | UI de Airflow y credenciales del admin (SimpleAuthManager) | `8085` / `admin` / `admin` |
| `MEDICITAS_CONTROL` | Directorio compartido para locks (`pipeline.lock`, `queries.lock`) y `publishing.json` | `/opt/medicitas/control` |

### Zona persistente compartida

El volumen `olap_data`, montado en `/opt/medicitas/olap`, es la **única zona de datos** compartida por `olap-extractor`, Airflow, Spark y el metastore:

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

Las rutas de ejecución no cambiaron: los datos gestionados están en `/opt/warehouse` y el control de publicación en `/opt/medicitas/control`. El metastore mantiene su catálogo Derby en `analytics/metastore/` y las tablas gestionadas de Hive siguen en `analytics/warehouse/` (`/opt/warehouse`), montado también en Spark y Airflow. Los metadatos de Superset viven en SQLite dentro de `superset_home`, y los de Airflow en SQLite dentro de `airflow_home`. Ninguno de los tres es la fuente de datos de Superset: Superset solo consulta Spark SQL por el Thrift Server.

`analytics/pipelines/config.py` centraliza las rutas:

| Constante | Valor por defecto | Uso |
|---|---|---|
| `OLAP_DATA_DIR` | `/opt/medicitas/olap` | `raw/` y `state/watermarks.json` |
| `OLAP_RAW_DIR` | `<OLAP_DATA_DIR>/raw` | Lotes con `_MANIFEST.json` y Parquet |
| `WAREHOUSE_DIR` | `/opt/warehouse` | Generaciones Parquet y tablas del catálogo |
| `REJECTS_DIR` | `<WAREHOUSE_DIR>/rejects` | Filas rechazadas con motivo |
| `CONTROL_DIR` | `/opt/medicitas/control` | `publishing.json`, `pipeline.lock`, `queries.lock` |
| `METRICS_FILE` | `<ANALYTICS_DIR>/metrics/dag_runs.jsonl` | Métricas por ejecución |
| `SQL_DIR` | `<ANALYTICS_DIR>/sql` | `catalogo.sql`, `indicadores.sql` |
| `SCHEMA_VERSION` | `1.0.0` | Contrato de lote crudo |

Composición relevante del servicio `airflow`:

- `PYTHONPATH=/opt/medicitas/pipelines:/opt/medicitas`.
- `SPARK_MASTER_URL=local[2]` (el plan preveía clúster; en Compose se ejecuta Spark local dentro del contenedor).
- Metastore por defecto `thrift://hive-metastore:9083` (`spark.py` permite anularlo).
- Montajes: `dags`, `pipelines`, `benchmark`, `metrics`, `sql`, `superset`, `tests`, `warehouse`, `olap_data` y `olap_publication`.

`analytics/pipelines/spark.py::build_session()` usa esos valores y permite `MEDICITAS_DERBY_DIR` para un metastore aislado en pruebas. Las tareas crean y cierran su propia sesión Spark (`try/finally`).

---

## 5. Estructura de código

```text
analytics/
├── dags/medicitas_olap.py     # DAG de extracción, validación, transformación, carga y verificación
├── pipelines/                 # fases del pipeline (config.py y requirements.txt compartidos)
│   ├── extract/               # extractor, esquemas Arrow sin PII, estado y CLI con pipeline.lock
│   ├── validate/              # manifiesto, ventana, huecos e idempotencia (sin Spark)
│   ├── transform/             # modelo dimensional, SCD tipo 2 (dim_profesional), rechazos y Parquet
│   ├── load/                  # publicación atómica, journal y bloqueos (queries.lock)
│   ├── cli/                   # entrypoint manual de publicación y recuperación (--recover)
│   ├── observability.py       # registro JSONL de ejecuciones
│   └── spark.py               # sesión Spark compartida por el DAG
├── benchmark/                 # generate_dataset.py y run_benchmark.py (E2-12 / R6)
│                              # results_e2_12.json (datos crudos del experimento)
├── sql/                       # catalogo.sql (SCD2) e indicadores.sql (con poda por mes_atencion)
├── images/                    # Dockerfiles de Airflow (con target olap-tests), Superset y extractor
├── superset/                  # superset_config.py, bootstrap_superset.py (roles/RLS)
│                              # y dashboards/tablero-superset.zip
├── thrift/                    # gate.py y start-thrift.sh
├── metrics/                   # dag_runs.jsonl (montado en /opt/medicitas/metrics)
├── metastore/                 # Derby del Hive Metastore (generado, ignorado por Git)
├── tests/                     # 159 pruebas OLAP (extracción, Spark, DAG, SCD2, control, benchmark y CA7)
└── warehouse/                 # Parquet gestionado por Hive y rechazos (generado, ignorado por Git)
```

`pipelines/requirements.txt` comparte las dependencias de ejecución (`psycopg`, `pyarrow`). La imagen de Airflow instala el target `olap-tests` con `pytest` para ejecutar la suite OLAP unificada; el detalle de pruebas está en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md).

---

## 6. Origen e ingesta confiable E2-1 a E2-3

Los requisitos **E2-1**, **E2-2** y **E2-3**, los controles de privacidad y menor privilegio (**E2-10**) y la evidencia de **R1** (junto con CA2 y CA4) se implementan en esta fase.

### 6.1 Datos de origen y esquemas de extracción

Los cambios mínimos no destructivos al OLTP están definidos de forma idempotente en [`Project_MediCitas_API/MediCitas/Sql/003-olap-extraction.sql`](../Project_MediCitas_API/MediCitas/Sql/003-olap-extraction.sql) y se aplican automáticamente en el arranque por [`Database.cs`](../Project_MediCitas_API/MediCitas/Database.cs), sin alterar ninguna firma ni prueba de la Etapa 1:

1. **Versionamiento monotónico y rastreo de cambios en `cita`**:
   - `version INT NOT NULL DEFAULT 1` (`CHECK (version >= 1)`): inicia en `1` al insertar y se incrementa (`OLD.version + 1`) en cada `UPDATE` dentro de `fn_cita_before_update()`, en la **misma transacción de negocio**. Permite que el ETL aguas abajo resuelva registros atrasados sin revertir estados más recientes.
   - `actualizada_en TIMESTAMPTZ NOT NULL DEFAULT now()`: marca temporal de la última transición confirmada de la cita.
   - `cambio_seq BIGINT NOT NULL DEFAULT nextval('seq_cita_cambio')` (`UNIQUE`): secuencia global estrictamente monotónica asignada en cada `INSERT` y `UPDATE` de `cita` dentro de la misma transacción.
2. **Prohibición de borrado físico en `cita`**: el trigger `trg_cita_sin_borrado` (`BEFORE DELETE ON cita`) rechaza cualquier `DELETE` físico con `SQLSTATE 42501` (`insufficient_privilege`). Cancelaciones y reprogramaciones se representan exclusivamente mediante estados (`cancelada`, `reprogramada`).
3. **Marca de cambio en `profesional`**: `actualizado_en TIMESTAMPTZ NOT NULL DEFAULT now()` mantenida por `trg_profesional_before_update` para facilitar el seguimiento de atributos en SCD tipo 2.
4. **Cuenta de permisos mínimos y exclusión estricta de PII**:
   - Rol `app_olap_extractor` asignado al usuario dedicado `medicitas_olap`, con `NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`.
   - `REVOKE ALL` sobre **todas las tablas base** (`paciente`, `nota_clinica`, `registro_auditoria`, `usuario`, `cita`, `db_error`, etc.).
   - Únicamente `SELECT` sobre 4 vistas analíticas proyectadas (`v_olap_citas`, `v_olap_clinicas`, `v_olap_servicios`, `v_olap_profesionales`) y `EXECUTE` sobre `fn_olap_corte_citas()`.
   - **Nunca se extraen** `id_paciente`, identificaciones, teléfonos, correos, `token_sub`, direcciones IP ni notas clínicas.

Los esquemas están definidos en [`analytics/pipelines/extract/schemas.py`](../analytics/pipelines/extract/schemas.py) con `pyarrow.Schema` estricto y `SCHEMA_VERSION = 1.0.0` (sin inferencia dinámica).

#### `citas.parquet` — vista `v_olap_citas`, extracción incremental

| Columna | Tipo Parquet / Arrow | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Identificador del tenant (clínica) |
| `id_cita` | `int32` | No | Identificador de la cita dentro de la clínica |
| `id_cita_origen` | `int32` | Sí | Cita reprogramada de la que proviene |
| `id_profesional` | `int32` | No | Profesional asignado |
| `id_servicio` | `int32` | No | Servicio reservado |
| `creada_utc` | `timestamp[us, tz=UTC]` | No | Instante de creación de la reserva |
| `hora_inicio_utc` | `timestamp[us, tz=UTC]` | No | Inicio programado |
| `hora_fin_utc` | `timestamp[us, tz=UTC]` | No | Fin programado (calculado por duración del servicio) |
| `estado` | `string` | No | Último estado confirmado (`reservada`, `atendida`, `ausente`, `cancelada`, `reprogramada`) |
| `motivo_cancelada` | `string` | Sí | Motivo de cancelación (solo cuando `estado = 'cancelada'`) |
| `version` | `int32` | No | Versión monotónica por cita (`1, 2, ...`) |
| `actualizada_en_utc` | `timestamp[us, tz=UTC]` | No | Marca temporal de última actualización confirmada |
| `cambio_seq` | `int64` | No | Secuencia global única de cambio usada como cursor de ventana |

#### `clinicas.parquet` — vista `v_olap_clinicas`, snapshot

| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clave de negocio de la clínica |
| `nombre` | `string` | No | Nombre de la clínica |
| `identificador` | `string` | No | Identificador único |
| `zona_horaria` | `string` | No | Zona horaria IANA (`America/Costa_Rica`, etc.) |

#### `servicios.parquet` — vista `v_olap_servicios`, snapshot

| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clínica propietaria |
| `id_servicio` | `int32` | No | Clave de negocio del servicio |
| `id_especialidad` | `int32` | No | Identificador de especialidad |
| `especialidad` | `string` | No | Nombre de especialidad |
| `nombre` | `string` | No | Nombre del servicio |
| `duracion_min` | `int32` | No | Duración en minutos |

#### `profesionales.parquet` — vista `v_olap_profesionales`, snapshot

| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clínica propietaria |
| `id_profesional` | `int32` | No | Clave de negocio del profesional |
| `nombre_profesional` | `string` | No | Nombre sintético del profesional (`usuario.nombre_usuario`) |
| `id_especialidad` | `int32` | No | Especialidad actual |
| `especialidad` | `string` | No | Nombre de la especialidad actual |
| `activo` | `bool` | No | Estado activo del usuario profesional |
| `actualizado_en_utc` | `timestamp[us, tz=UTC]` | No | Última actualización del registro profesional |

### 6.2 Selección incremental, corte consistente y punto de control

No basta con el máximo `id_cita` ni con `actualizada_en` por sí solos: el primero pierde modificaciones posteriores sobre citas existentes (cancelaciones, reprogramaciones o desenlaces), y el segundo sufre empates de `now()` dentro de una misma transacción y commits tardíos de transacciones abiertas con `now()` anterior.

Estrategia implementada: ventana **(from_cambio_seq, cutoff_seq]** con corte `SHARE`.

1. En cada extracción, [`analytics/pipelines/extract/extractor.py`](../analytics/pipelines/extract/extractor.py) abre una transacción PostgreSQL e invoca `SELECT cutoff_seq, cutoff_ts, total_citas FROM fn_olap_corte_citas()`.
2. `fn_olap_corte_citas()` (`SECURITY DEFINER`) ejecuta `LOCK TABLE cita IN SHARE MODE`: espera a que terminen todas las transacciones de escritura en vuelo sobre `cita`, pausa brevemente nuevas escrituras durante la lectura del delta (permitiendo lecturas simultáneas del OLTP) y fija `cutoff_seq = COALESCE(MAX(cambio_seq), 0)`.
3. En la misma transacción se consulta `v_olap_citas WHERE cambio_seq > from_seq AND cambio_seq <= cutoff_seq ORDER BY cambio_seq ASC` (`from_seq = 0` en modo `initial`; `from_seq = extraction.last_cambio_seq` en modo `incremental`), más las 3 vistas de dimensiones, y se cierra inmediatamente la transacción liberando el bloqueo.
4. **Garantías:** sin pérdida de modificaciones (cada actualización asigna un nuevo `cambio_seq`), sin huecos por empates (secuencia estrictamente única aunque compartan microsegundo) y sin huecos por commits tardíos (el `LOCK TABLE ... IN SHARE MODE` drena escrituras activas antes de fijar el corte).

`state/watermarks.json` se actualiza de forma atómica (`.tmp` + `fsync` + `os.replace`) y separa dos puntos de control:

- **`extraction`**: `last_cambio_seq`, `last_actualizada_en_utc`, `last_batch_id`, `initial_cutoff_seq`, `initial_cutoff_ts_utc`. Solo avanza después de escribir, releer, validar y promover atómicamente el lote crudo.
- **`warehouse`**: `last_applied_batch_id`, `last_applied_cambio_seq`, `applied_batches`, `pending_batches`. Permite que la carga al warehouse reintente lotes pendientes sin acoplarse al cursor de extracción.

### 6.3 Lotes crudos recuperables y protocolo ante fallas

Los archivos se almacenan en el volumen persistente compartido `olap_data`, montado en `/opt/medicitas/olap`:

```text
/opt/medicitas/olap/
├── raw/
│   └── batch_20261202T171500Z_incremental_a1b2c3d4/
│       ├── citas.parquet
│       ├── clinicas.parquet
│       ├── servicios.parquet
│       ├── profesionales.parquet
│       └── _MANIFEST.json
└── state/
    ├── watermarks.json
    └── extraction_log.jsonl
```

1. Todo lote se escribe inicialmente en `raw/.tmp_<batch_id>/` con un `_MANIFEST.json` preliminar en `status: "IN_PROGRESS"`.
2. Cada tabla se serializa en Parquet con compresión Snappy y esquema Arrow explícito, y se relee de disco verificando conteo exacto, esquema, rango `(from_cambio_seq, to_cambio_seq]`, unicidad de `cambio_seq` y hash **SHA-256**.
3. Solo al pasar todas las verificaciones se escribe `_MANIFEST.json` definitivo con `status: "COMPLETE"` (archivo temporal + `fsync` + `os.replace`) y se promueve atómicamente `.tmp_<batch_id>/` → `<batch_id>/` con `os.replace()`.
4. `validate_batch_directory()` y `list_ready_batches()` rechazan cualquier carpeta `.tmp_*`, cualquier lote sin `status == "COMPLETE"` o con discrepancia de conteo, esquema o SHA-256.
5. **Recuperación ante fallas:**
   - Falla durante escritura (`mid_write`) o antes de promover (`before_commit_dir`): el lote incompleto queda aislado en `.tmp_*`, el punto de control de extracción no avanza y el siguiente reintento extrae desde el último corte seguro.
   - Falla tras promover el lote pero antes de persistir `watermarks.json` (`after_manifest_before_watermark`): el reintento relee desde el último punto de control seguro (relecturas idempotentes aguas abajo, nunca pérdidas silenciosas).
   - Todos los lotes completados se conservan íntegros en `raw/` para auditoría y reprocesamiento.

### 6.4 Comandos de la CLI de extracción

```bash
# El servicio olap-extractor está tras el perfil `olap` y entra por
# analytics/pipelines/extract/cli.py, que mantiene pipeline.lock
# durante toda la extracción para no competir con la publicación.

docker compose --profile olap run --build --rm olap-extractor --mode initial
docker compose --profile olap run --rm olap-extractor --mode incremental
docker compose --profile olap run --rm olap-extractor --list-batches
docker compose --profile olap run --rm --entrypoint pytest olap-extractor -v tests/test_extraction_e2_1_to_3.py
```

---

## 7. Carga histórica e incremental E2-4

### 7.1 Decisión de modo en `extraer`

- Si `params.batch_id` no está vacío: no extrae; devuelve `modo="reproceso"` y `omitido=True` para que el resto del DAG trabaje sobre ese lote.
- Si está vacío: `initialize_locks(CONTROL_DIR)` y `with lock(CONTROL_DIR / "pipeline.lock")`; `load_state(OLAP_DATA_DIR)` decide el modo: `initial` si `extraction.initial_cutoff_seq` es `None`, si no `incremental`. El valor `auto` resuelve ese modo; también se puede forzar `initial` o `incremental`. `run_extraction(mode=modo)` se ejecuta en el mismo proceso de Airflow y devuelve el `batch_id` y los conteos por entidad.

La decisión de **llamar a la extracción desde el DAG** se tomó en el plan original; por eso la imagen de Airflow instala `psycopg` y `pyarrow` desde `analytics/pipelines/requirements.txt`.

### 7.2 Validación y clasificación del lote en `validar`

- `load_manifest(OLAP_RAW_DIR, batch_id)` comprueba el patrón del ID, que el manifiesto exista, `status="COMPLETE"`, identidad del lote, `schema_version=1.0.0`, modo `initial`/`incremental` y `0 <= from <= to` (`from=0` en histórico).
- `validate_batch_directory(directory)` revalida los cuatro Parquet contra SHA-256, esquema y conteos del manifiesto.
- `classify_batch(state, manifest, batch_id, checksum)` devuelve `inicial`, `incremental`, `ya_aplicado` u `obsoleto`, según corte confirmado, lote ya aplicado con el mismo digest, existencia de histórico, huecos (`from > last_applied_cambio_seq`) y cortes obsoletos.

### 7.3 Generación según el modo

- Para `inicial`: `prepare()` genera el snapshot en `WAREHOUSE_DIR/medicitas_e2_initial`.
- Para `incremental`: `stage_incremental()` genera una nueva generación Parquet y devuelve `entries` con las ubicaciones a publicar.

Un incremento nunca recarga toda la base analítica: si una cita cambia de mes, se reconstruyen la partición anterior y la nueva, y se conservan las demás ubicaciones de hechos. Sin rechazos, el total de hechos debe igualar el total del manifiesto; con rechazos, `válidos ≤ total` y la diferencia se reporta en las métricas de la ejecución.

---

## 8. Transformación PySpark E2-5

La tarea `transformar_spark` genera el modelo dimensional, la cuarentena y el diario `publishing.json`:

- Si existe `CONTROL_DIR/publishing.json`, no regenera: marca `recuperar=True` para que `cargar` reanude el diario.
- Si la decisión es `ya_aplicado` u `obsoleto`, no abre Spark. En `obsoleto` llama a `document_batch(..., obsolete=True)` para registrar el lote sin revertir el corte.
- Escribe el diario con `journal_info()` ampliado con `entries`, `expected`, `applied_rows` y `metrics`.

**Validación y calidad.** Spark verifica hashes, columnas, conteos, claves únicas, campos obligatorios y referencias antes de publicar. Las filas que incumplen una regla se escriben en `/opt/warehouse/rejects/<lote>/` (`REJECTS_DIR/<batch_id>/`) con `entidad`, `regla`, `motivo_rechazo`, `batch_id` y `rechazado_en_utc`. El pipeline continúa con las válidas y ajusta la reconciliación, reportando `leídos/válidos/rechazados` en las métricas de la ejecución. Las reglas granulares incluyen zonas horarias de Costa Rica y Panamá, cruce de fin de mes, deduplicación inter-ejecución, versión ganadora y las FK `fk_clinica`, `fk_profesional` y `fk_servicio`. La transformación no usa `pandas`.

Módulos implicados: `analytics/pipelines/transform/model.py` (modelo dimensional), `rejects.py` (cuarentena y métricas) y `generation.py` (`prepare()`, `stage_incremental()`, `sync_snapshot()`).

---

## 9. DAG de Airflow E2-6

`analytics/dags/medicitas_olap.py` es un DAG único con cinco tareas encadenadas; extracción, validación, generación Spark, publicación y verificación están cableadas y no hay tareas `paso_through`.

| Tarea | Función real | Entrada | Salida por XCom |
|---|---|---|---|
| `extraer` | Obtiene un lote crudo nuevo o reutiliza uno indicado | `params` (`batch_id`, `modo`) | `batch_id`, `modo`, `omitido`, `leidos`, `tiempos` |
| `validar` | Valida manifiesto, hashes, esquema, conteos, ventana e idempotencia **sin Spark** | salida de `extraer` | `checksum`, `decision`, `manifest`, `window`, `leidos`, `tiempos` |
| `transformar_spark` | Genera el modelo dimensional, la cuarentena y el diario `publishing.json` | salida de `validar` | `estado` (`generado`/`recuperar`/`ya_aplicado`/`obsoleto`), `expected`, `metricas`, `tiempos` |
| `cargar` | Publica el diario con `finish()`, con bloqueo de lecturas y recuperación | salida de `transformar_spark` | `estado` (`aplicado`), `recuperar`, `metricas`, `tiempos` |
| `verificar` | Consulta indicadores del periodo, escribe el JSONL de métricas | salida de `cargar` | `estado_final`, `indicadores`, `periodo`, `tiempos` |

La dependencia se declara encadenando los resultados:

```python
extraido = extraer()
validado = validar(extraido)
transformado = transformar_spark(validado)
cargado = cargar(transformado)
verificar(cargado)
```

Cada tarea usa `_timed()` para acumular `inicio`, `fin` y `duracion_s` en la clave `tiempos`; el diccionario viaja por XCom de tarea en tarea y `verificar` lo vuelca al registro JSONL.

### 9.1 Parámetros y controles de ejecución

| Parámetro / control | Valor |
|---|---|
| `dag_id` | `medicitas_olap` |
| `schedule` | `@hourly` (`CronTriggerTimetable`, expresión `0 * * * *`) |
| `start_date` | `2026-12-01T00:00:00+00:00` |
| `catchup` | `False` |
| `max_active_runs` | `1` (evita solapamientos sobre `olap_data`) |
| `retries` | `2` por tarea |
| `retry_delay` | `1 min` |
| `execution_timeout` | `30 min` por tarea |
| `tags` | `olap`, `etl`, `spark` |
| `batch_id` | Reprocesar un lote existente |
| `modo` | `auto` / `initial` / `incremental` |
| `periodo_desde`, `periodo_hasta` | Rango de verificación |

Disparo manual:

```bash
docker compose exec -T airflow airflow dags test medicitas_olap 2026-12-05T00:00:00 \
  --conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'
```

### 9.2 Métricas de ejecución

`analytics/metrics/dag_runs.jsonl` guarda una línea por DagRun con:

```json
{
  "dag_run_id": "manual__...",
  "dag_id": "medicitas_olap",
  "batch_id": "...",
  "modo": "...",
  "estado": "aplicado",
  "inicio": "...", "fin": "...", "duracion_total_s": 0,
  "tareas": {"extraer": {}, "validar": {}, "transformar_spark": {}, "cargar": {}, "verificar": {}},
  "metricas": {"leidos": {}, "validos": {}, "rechazados": {}, "aplicados": 0},
  "indicadores": {"citas": 0, "ausentismo_pct": null, "cancelacion_pct": null, "anticipacion_horas": null, "ultima_carga": "..."},
  "periodo": {"desde": "...", "hasta": "..."},
  "params": {"batch_id": "...", "modo": "...", "periodo_desde": "...", "periodo_hasta": "..."}
}
```

`observability.py::write_run_metric()` hace append con `fsync`; el archivo está en un bind mount de `analytics/metrics`, por lo que sobrevive a `airflow_home`. El historial de DagRuns de la UI de Airflow vive en el volumen `airflow_home` (no versionado); el registro persistente del proyecto es este JSONL.

---

## 10. Modelo dimensional y SCD tipo 2 E2-7 y R7

`medicitas_olap.fact_cita` conserva el último estado de cada `(id_clinica, id_cita)`, su versión, secuencia, cita de origen y fechas UTC de creación, atención programada, fin y actualización. La anticipación es la diferencia en horas entre creación y atención. `mes_atencion` usa el calendario local de la clínica y permite consultar o reconstruir meses completos con un número moderado de particiones.

| Dimensión | Clave sustituta | Origen y atributos |
|---|---|---|
| Clínica | `C:<clínica>` | ID de clínica, nombre, identificador y zona horaria. |
| Profesional (SCD tipo 2) | `P:<clínica>:<profesional>:v<version_dim>` | IDs de clínica y profesional, nombre, especialidad (`id_especialidad`, `especialidad`), `activo`, `actualizado_utc`, `version_dim`, `vigente_desde`, `vigente_hasta` y `es_actual`. |
| Servicio | `S:<clínica>:<servicio>` | IDs de clínica y servicio, nombre, especialidad y duración. |
| Fecha | `YYYYMMDD` | Fecha local, año, mes y día. El hecho la referencia para creación y atención. |

Las tablas y vistas del catálogo son `dim_clinica`, `dim_profesional`, `dim_servicio`, `dim_fecha`, `fact_cita`, `v_citas` y `v_ultima_carga`; se consultan por nombre desde una sesión nueva gracias al catálogo Hive. `v_citas` incluye `id_profesional`, `id_servicio`, `clinica_etiqueta` y `profesional_etiqueta`: `indicadores.sql` agrupa por IDs para no mezclar profesionales con el mismo nombre, y `bootstrap_superset.py` reescribe los `groupby` de los gráficos.

**Política para dimensiones aún no disponibles:** si en el corte una cita referencia una clínica, profesional o servicio que no existe en el lote, no se inventa una clave sustituta ni se publica un hecho huérfano. La fila se envía a cuarentena con la regla `fk_clinica`, `fk_profesional` o `fk_servicio` y podrá reprocesarse en un lote posterior cuando la dimensión aparezca. Si un profesional cambia de especialidad, se cierra la versión vigente y se abre una nueva; si solo cambia el estado de una cita, esta conserva su `profesional_sk` histórico.

### 10.1 Dimensión histórica `dim_profesional` (SCD tipo 2)

Para conservar la especialidad histórica de cada profesional sin alterar hechos pasados (módulo obligatorio para grupos de tres), `medicitas_olap.dim_profesional` implementa Slowly Changing Dimension tipo 2:

- **Clave de negocio y clave sustituta estable**: cada versión de `(id_clinica, id_profesional)` recibe `version_dim` incremental (`1, 2, ...`) y clave sustituta determinista `P:<id_clinica>:<id_profesional>:v<version_dim>`. Reconstruir el Parquet completo de la dimensión en cargas incrementales nunca regenera ni modifica claves de versiones anteriores.
- **Atributos rastreados**: `profesional`, `id_especialidad`, `especialidad` y `activo`. Repetir un lote o actualizar `actualizado_utc` sin cambios en estos atributos es idempotente y no crea una nueva versión.
- **Intervalos de vigencia sin solapes**: cada versión usa el intervalo semiabierto `[vigente_desde, vigente_hasta)` en UTC. La versión inicial (`version_dim = 1`) nace en `1900-01-01 00:00:00` para cubrir todo el histórico inicial y las versiones abiertas usan `vigente_hasta = 9999-12-31 23:59:59` con `es_actual = true`. Al detectarse un cambio, la versión activa se cierra exactamente en `actualizado_utc` (`es_actual = false`) y la nueva versión abre en ese mismo instante (`es_actual = true`), garantizando contigüidad sin huecos ni solapes. Antes de escribir la generación, `validate_scd2_profesional()` verifica unicidad de `profesional_sk`, una única versión actual por profesional, `vigente_desde < vigente_hasta` y cero solapamientos.
- **Instante de negocio y estabilidad ante cambios de estado**: las citas nuevas se asocian a `dim_profesional` mediante el instante de negocio `creada_utc` (`creada_utc >= vigente_desde AND creada_utc < vigente_hasta`). Las citas ya existentes en `fact_cita` que reciben actualizaciones de estado (`reservada → atendida`, `cancelada`, `ausente` o `reprogramada`) preservan explícitamente su `profesional_sk` previo (`COALESCE(prev.profesional_sk, resolved_sk)`), por lo que un cambio de estado posterior nunca las desplaza a la versión vigente actual. En una reprogramación, la nueva cita sucesora tiene su propia `creada_utc` y se asocia a la vigencia correspondiente a su creación.
- **Límite declarado sobre correcciones retroactivas**: el extractor OLAP lee el estado vigente de `v_olap_profesionales` al momento de cada corte y no un registro de auditoría de cambios intermedios del OLTP. En consecuencia: (1) si un profesional cambia de especialidad más de una vez entre dos extracciones consecutivas, solo se observa el estado final del corte; (2) si en el OLTP se edita retroactivamente la especialidad o `actualizado_en` con una fecha anterior a citas ya publicadas en lotes previos, los hechos previamente publicados conservan su `profesional_sk` histórico y no se reasocian retroactivamente salvo mediante una recarga histórica completa planificada.

---

## 11. Idempotencia, publicación y recuperación E2-8

- `extraction` y `warehouse` son puntos de control independientes en `state/watermarks.json`. El primero solo avanza tras persistir y validar el lote crudo; el segundo se actualiza al publicar.
- `classify_batch()` evita huecos, duplicados y reversiones: exige corte confirmado, comprueba el digest del manifiesto y descarta cortes obsoletos.
- El publicador compara el corte del lote con el último corte aplicado. Rechaza los huecos y conserva la versión mayor por cita. Una reprogramación conserva el registro original y el vínculo de la sucesora. Repetir un lote devuelve `ya_aplicado` con cero cambios.
- Prepara y valida una generación Parquet separada; una cita que cambia de mes reconstruye la partición anterior y la nueva.
- `publishing.json`, dentro del volumen `olap_publication`, registra las operaciones pendientes y completadas. Si existe tras una falla, el DAG no regenera: marca `recuperar` y `cargar` llama a `finish(..., fail_after=0)` para completar las entradas pendientes.
- `finish()` mantiene `queries.lock`, espera las sesiones Thrift en curso hasta 180 segundos, aplica `ALTER TABLE ... SET LOCATION`, valida conteos de `fact_cita`/`v_citas`, actualiza `ultima_carga` con la hora real de publicación (`confirmed_at`), registra el lote y elimina el diario. Mientras tanto, el gate de Thrift bloquea consultas nuevas y Superset devuelve HTTP 503. El OLTP sigue disponible.
- Para simular una interrupción, se añade `--fail-after-partitions 1` al primer intento de publicar un lote nuevo con cambios; la recuperación se ejecuta con:

```sh
docker compose --profile olap run --rm warehouse --recover
```

- `trigger_rule="all_success"` (por defecto) impide que tareas dependientes aparezcan como exitosas si una anterior falló.

---

## 12. Indicadores y dashboard E2-9

### 12.1 Consultas y fórmulas

```sh
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline \
  -u jdbc:hive2://localhost:10000/medicitas_olap -n hive \
  --hivevar clinica=1 --hivevar desde=2026-10-01 --hivevar hasta=2026-11-01 \
  -f /opt/medicitas/sql/indicadores.sql
```

| Indicador | Fórmula |
|---|---|
| Citas por estado y periodo | Conteo de citas, con `reprogramada` como estado independiente. |
| Ausentismo | `100 × ausentes / (atendidas + ausentes)`. |
| Cancelación | `100 × canceladas / (reservadas + atendidas + ausentes + canceladas)`. |
| Anticipación | Promedio de horas entre creación y atención para citas cuyo estado final es distinto de `reprogramada`. Una cita sucesora usa su propia fecha de creación. |

Un denominador vacío devuelve `NULL`. El extremo superior del periodo es exclusivo en las consultas SQL. `analytics/sql/indicadores.sql` incluye la poda estática por `mes_atencion` descrita en la [sección 15](#15-optimización-medida-e2-12-y-r6); la tarea `verificar` construye un filtro equivalente sobre `v_citas`, valida que `periodo_desde` y `periodo_hasta` sean `YYYY-MM-DD` y calcula total, ausentismo, cancelación, anticipación media y `ultima_carga.lote`.

### 12.2 Dashboard y aprovisionamiento

El dashboard [`medicitas-olap`](http://localhost:8088/superset/dashboard/medicitas-olap/) usa el usuario evaluador `admin` (contraseña `SUPERSET_ADMIN_PASSWORD`) o las cuentas restringidas por clínica `clinica1`..`clinica6` (contraseña `SUPERSET_CLINIC_PASSWORD`). Filtra por clínica y periodo de atención; aplica los desgloses por profesional o servicio según el gráfico. La última carga muestra el ID y la hora UTC de publicación.

La inicialización de Superset —migraciones, usuario `admin`, importación de `tablero-superset.zip`, cuentas/roles por clínica y reglas RLS— se ejecuta automáticamente al arrancar mediante `analytics/images/superset/entrypoint.sh` y `analytics/superset/bootstrap_superset.py`. El import del dashboard no es fatal: `bootstrap_superset.py` se ejecuta **en segundo plano**, reimporta el dashboard y reintenta hasta que el esquema `medicitas_olap` existe. Superset sirve `/health` desde el primer arranque y aplica roles, RLS y RBAC en cuanto se carga el primer lote; por eso `docker compose up -d --build` deja la pila operativa sin pasos manuales. La caché de datos (`DATA_CACHE_CONFIG`), la caché general (`CACHE_CONFIG`) y los resultados asíncronos están deshabilitados (`NullCache` + encabezado `Cache-Control: no-store`).

---

## 13. Privacidad y aislamiento E2-10

Además de la cuenta de mínimo privilegio y las vistas sin PII de la [sección 6](#6-origen-e-ingesta-confiable-e2-1-a-e2-3), Superset aplica esta política de aislamiento (CA7):

- **Roles de mínimo privilegio por clínica (`Clinica_1`..`Clinica_6`)**: cada cuenta `clinica<id>` tiene asignado exclusivamente el rol `Clinica_<id>`. El rol concede lectura del dashboard `medicitas-olap`, de sus gráficos y `datasource_access` únicamente sobre `v_citas` y `v_ultima_carga`. Excluye explícitamente SQL Lab, acceso a nivel de base de datos/tablas base (`fact_cita`, `dim_*`) y cualquier permiso de escritura sobre datasets, reglas RLS, conexiones, gráficos o dashboards.
- **Seguridad por filas (RLS)**: las reglas `rls_clinica_<id>` (`filter_type = Regular`, cláusula `id_clinica = <id>`) se aplican automáticamente sobre todos los datasets expuestos que contienen la columna `id_clinica` (`v_citas`). `v_ultima_carga` contiene únicamente la marca global de frescura del warehouse (`lote`, `actualizado_utc`), sin datos de clínicas ni pacientes.
- **Aislamiento de dashboards (`DASHBOARD_RBAC = True`)**: el acceso a cada dashboard se gobierna por roles explícitos; una cuenta de clínica no puede consultar dashboards restringidos a otra clínica ni al administrador.

Verificación automatizada contra Superset vivo:

```sh
docker compose exec -T \
  -e SUPERSET_BASE_URL=http://superset:8088 \
  -e SUPERSET_ADMIN_PASSWORD=admin \
  -e SUPERSET_CLINIC_PASSWORD=MediCitasOlap123! \
  airflow python /opt/medicitas/tests/test_superset_isolation_ca7.py -v
```

---

## 14. Ejecución local y reproducibilidad E2-11

### 14.1 Arranque

```bash
cp .env.example .env
docker compose up -d --build
```

`--remove-orphans` retira el contenedor viejo `analytics-postgres` que ya no está en el compose:

```bash
docker compose up -d --build --remove-orphans
```

En un clone nuevo, `cp .env.example .env` es el único paso previo. La API depende únicamente de `bd`, `auth` y `redis`; si Spark, Superset o Airflow caen, el servicio REST sigue arrancando.

### 14.2 Carga manual y recorrido operativo

```bash
# Histórico e incremento por CLI (la extracción se detalla en la sección 6)
docker compose --profile olap run --build --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose --profile olap run --rm olap-extractor --mode incremental --batch-id incremento-01
docker compose --profile olap run --rm warehouse --batch incremento-01

# Publicación interrumpida
docker compose --profile olap run --rm warehouse --recover

# DAG manual: carga automática o reproceso por lote/periodo
docker compose exec -T airflow airflow dags test medicitas_olap
docker compose exec -T airflow airflow dags test medicitas_olap 2026-12-05T00:00:00 \
  --conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'

# Recorrido operativo completo (advierte: modifica el OLTP de prueba)
./scripts/olap-e2e.sh

# Reimportar el dashboard tras editar el zip
docker compose exec -T superset superset import-dashboards \
  -p /opt/medicitas/superset/dashboards/tablero-superset.zip -u admin
docker compose exec -T superset python /opt/medicitas/superset/bootstrap_superset.py
```

Si ya existe un histórico crudo completo, se omite la extracción y se indica su ID al publicador.

### 14.3 Benchmark, métricas y persistencia

```bash
# Benchmark reproducible E2-12 (600 000 citas, semilla 20261205, 5 corridas alternadas)
docker compose exec -T airflow python -m benchmark.run_benchmark \
  --rows 600000 --seed 20261205 --clinics 4 --months 12 --runs 5 --warmup 2 \
  --output-json /opt/medicitas/benchmark/results_e2_12.json \
  --output-md /opt/medicitas/benchmark/optimizacion_e2_12.md

# Rechazos y métricas
docker compose exec -T airflow ls -R /opt/warehouse/rejects
tail -n 5 analytics/metrics/dag_runs.jsonl

# Persistencia tras reinicio (CA1)
./scripts/verify-persistence.sh
```

### 14.4 Verificación del entorno

- `docker compose ps`: todos los servicios `healthy`, sin `analytics-postgres`.
- `curl localhost:8080/health` y `/ready` → `200`; `localhost:8088/health` → `200`.
- `curl localhost:8085/api/v2/version` → `200` (Airflow).
- `docker compose logs airflow`: `airflow standalone` levanta api-server, scheduler, dag-processor y triggerer; el login es `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
- `docker compose exec airflow airflow dags list` incluye `medicitas_olap` (5 tareas, `max_active_runs=1`) y los dag runs terminan en `success`.
- PyHive en Superset conecta con `spark-thrift-server:10000` y `SHOW DATABASES` devuelve `default`: el metastore Derby atiende el catálogo compartido con Spark.

---

## 15. Optimización medida E2-12 y R6

### 15.1 Objetivo y cuello de botella identificado

Las consultas analíticas de `analytics/sql/indicadores.sql` y del dashboard filtran siempre por clínica y periodo de atención (`fecha_atencion >= desde AND fecha_atencion < hasta`) a través de `dim_fecha`. Sin embargo, la tabla de hechos `fact_cita` está particionada en Parquet por `mes_atencion` (`YYYY-MM`).

Al inspeccionar el plan físico (`EXPLAIN FORMATTED`) de la consulta original (**Baseline**), se observa el cuello de botella: sin línea `PartitionFilters:` en el nodo `Scan parquet` de `fact_cita`, Spark no deriva un filtro estático sobre `mes_atencion` a partir del predicado en `dim_fecha.fecha`, por lo que escanea **los 12 meses completos** (12 archivos Parquet, 600,000 filas) para calcular un solo mes.

**Modificación evaluada (Variante Optimizada)**: añadir el predicado equivalente sobre la columna de partición:

```sql
AND f.mes_atencion >= date_format(DATE '2026-10-01', 'yyyy-MM')
AND f.mes_atencion <= date_format(date_sub(DATE '2026-11-01', 1), 'yyyy-MM')
```

Para cualquier intervalo semiabierto `[desde, hasta)` con `desde < hasta`, este predicado es matemáticamente equivalente y permite que Catalyst aplique *Constant Folding* y **Partition Pruning estático**, reduciendo el escaneo a la partición del periodo (`1` de `12` meses, ~91.7 % menos archivos leídos) y manteniendo el filtro exacto por `d.fecha`.

### 15.2 Condiciones experimentales y conjunto reproducible

- **Comando reproducible**:

  ```sh
  docker compose exec -T airflow python -m benchmark.run_benchmark \
    --rows 600000 --seed 20261205 --clinics 4 \
    --months 12 --runs 5 --warmup 2 \
    --output-json /opt/medicitas/benchmark/results_e2_12.json \
    --output-md /opt/medicitas/benchmark/optimizacion_e2_12.md
  ```

- **Entorno medido** (constante para ambas variantes):
  - Sistema operativo: `Linux 7.3.7-2-cachyos-bore`
  - CPU / RAM del host: `16 vCPU` / `15.32 GiB`
  - Motor: Spark `3.5.10` (`local[2]`, `spark.sql.shuffle.partitions=8`), Python `3.12.16`
- **Dataset generado por código** (`analytics/benchmark/generate_dataset.py`):
  - Volumen: **600,000 citas** (`10.10 MiB` totales en Parquet), semilla determinista `20261205` (hash `xxhash64`).
  - Dimensiones: **4 clínicas**, **6 especialidades**, **48 profesionales** (incluyendo historial SCD tipo 2), **24 servicios**, **12 particiones mensuales** (`2026-01` a `2026-12`).
  - Justificación del volumen: representa aproximadamente 9× el volumen del seed operativo (`~61.7k` citas) distribuido a lo largo de un año completo, suficiente para que el costo de lectura/decodificación Parquet supere el overhead fijo de planificación en ejecución local sin requerir un clúster distribuido.
- **Consulta evaluada**: agregación conjunta de los cuatro indicadores (`total_citas`, `reprogramadas`, `ausentismo_pct`, `cancelacion_pct`, `anticipacion_horas`) por `(profesional, servicio)` para `id_clinica = 1` en `[2026-10-01, 2026-11-01)`.

### 15.3 Evidencia del plan físico

**Baseline** (sin `PartitionFilters`, escaneo completo de 12 meses):

```text
(1) Scan parquet
Output [8]: [id_clinica#201, clinica_sk#206, profesional_sk#207, servicio_sk#208, fecha_atencion_sk#210, estado#215, anticipacion_horas#216, mes_atencion#217]
Batched: true
Location: InMemoryFileIndex [file:/tmp/medicitas_benchmark/fact_cita]
PushedFilters: [IsNotNull(id_clinica), EqualTo(id_clinica,1), IsNotNull(clinica_sk), IsNotNull(profesional_sk), IsNotNull(servicio_sk), IsNotNull(fecha_atencion_sk)]
ReadSchema: struct<id_clinica:int,clinica_sk:string,profesional_sk:string,servicio_sk:string,fecha_atencion_sk:int,estado:string,anticipacion_horas:double>

(2) Filter
```

**Optimizada** (`PartitionFilters` activo sobre `mes_atencion`, poda a 1 mes):

```text
(1) Scan parquet
Output [8]: [id_clinica#201, clinica_sk#206, profesional_sk#207, servicio_sk#208, fecha_atencion_sk#210, estado#215, anticipacion_horas#216, mes_atencion#217]
Batched: true
Location: InMemoryFileIndex [file:/tmp/medicitas_benchmark/fact_cita]
PartitionFilters: [isnotnull(mes_atencion#217), (mes_atencion#217 >= 2026-10), (mes_atencion#217 <= 2026-10)]
PushedFilters: [IsNotNull(id_clinica), EqualTo(id_clinica,1), IsNotNull(clinica_sk), IsNotNull(profesional_sk), IsNotNull(servicio_sk), IsNotNull(fecha_atencion_sk)]
ReadSchema: struct<id_clinica:int,clinica_sk:string,profesional_sk:string,servicio_sk:string,fecha_atencion_sk:int,estado:string,anticipacion_horas:double>
```

### 15.4 Resultados medidos y verificación de equivalencia

- **Verificación de equivalencia**: `True` (comparación programática fila por fila en todas las corridas con tolerancia `1e-9`; `72` combinaciones `(profesional, servicio)` y `12,619` citas filtradas idénticas en ambas variantes).
- **Calentamiento (descartado de la tabla de estadísticas)**: Baseline `[1799.99, 688.42]` ms; Optimizada `[723.03, 516.61]` ms.

| Variante | Corrida 1 (ms) | Corrida 2 (ms) | Corrida 3 (ms) | Corrida 4 (ms) | Corrida 5 (ms) |
|---|---:|---:|---:|---:|---:|
| Baseline (sin poda) | 510.71 | 494.96 | 411.78 | 369.65 | 489.21 |
| Optimizada (poda `mes_atencion`) | 350.01 | 310.57 | 274.67 | 357.23 | 234.17 |

| Variante | Media (ms) | Mediana (ms) | Mín (ms) | Máx (ms) | Desv. Est. (ms) | CV (%) |
|---|---:|---:|---:|---:|---:|---:|
| Baseline (sin poda) | 455.26 | 489.21 | 369.65 | 510.71 | 61.29 | 13.46 |
| Optimizada (poda `mes_atencion`) | 305.33 | 310.57 | 234.17 | 357.23 | 51.77 | 16.96 |

- **Aceleración (mediana)**: **1.58×** (**36.52 %** de reducción de latencia). **Aceleración (media)**: **1.49×**.

Muestra de filas conciliadas (idénticas en ambas variantes):

| Profesional | Servicio | Citas | Reprogramadas | Ausentismo (%) | Cancelación (%) | Anticipación (h) |
|---|---|---:|---:|---:|---:|---:|
| `Dr. C1-P01` | `Consulta Cardiologia` | 186 | 15 | 20.0 | 9.94 | 114.05 |
| `Dr. C1-P01` | `Consulta Dermatologia` | 179 | 9 | 12.98 | 13.53 | 118.82 |
| `Dr. C1-P01` | `Consulta Ginecologia` | 158 | 14 | 10.62 | 13.89 | 120.53 |
| `Dr. C1-P01` | `Consulta Medicina General` | 190 | 10 | 16.9 | 11.67 | 115.93 |
| `Dr. C1-P01` | `Consulta Ortopedia` | 166 | 10 | 12.3 | 16.67 | 116.53 |

### 15.5 Análisis de caché, calentamiento, dispersión y limitaciones

1. **Calentamiento (JIT y metadatos Parquet)**: la corrida de calentamiento suele ser significativamente más lenta porque la JVM compila el código generado por Catalyst (*WholeStageCodegen*) y carga metadatos de esquema/clases Parquet. Separar y reportar explícitamente el warmup evita atribuir artificialmente el costo de compilación JIT a la primera variante ejecutada.
2. **Caché de Spark vs. caché de páginas del SO**: antes de cada ejecución se invoca `spark.catalog.clearCache()` y no se usa `.cache()` sobre los DataFrames. Sin embargo, el *page cache* del kernel mantiene bloques Parquet en RAM; por eso las corridas se ejecutan **alternadas (A, B, A, B, …)** para que ambas variantes operen bajo la misma temperatura del SO. En almacenamiento en disco frío o en red/objeto (S3/GCS), la ganancia sería aún mayor porque se ahorra latencia real de I/O.
3. **Dispersión**: el coeficiente de variación (`13.46 %` en baseline y `16.96 %` en optimizada) refleja el ruido normal de recolección de basura de la JVM y contención de CPU en un contenedor local `local[2]`; por ello la mediana es más robusta que el promedio aritmético.
4. **Limitaciones**:
   - Si el usuario solicita un rango que abarca el año completo (`12` meses), la poda no descarta meses y ambas variantes convergen al mismo costo.
   - Si la consulta filtra únicamente por `fecha_creacion_sk` (en lugar de `fecha_atencion`), el particionamiento por `mes_atencion` no aporta poda directa porque una cita puede crearse semanas antes del mes de atención.
   - La medición se ejecuta en Spark local dentro del contenedor de Airflow con `local[2]`; en un clúster multinodo entraría el costo de red en el shuffle, aunque las dimensiones pequeñas siguen beneficiándose de `BroadcastHashJoin`.

Esta optimización quedó aplicada en `analytics/sql/indicadores.sql` y en la tarea `verificar` del DAG. Los datos crudos están en `analytics/benchmark/results_e2_12.json`.

---

## 16. Pruebas

La matriz completa requisito–prueba–evidencia, los comandos reproducibles, el conjunto pequeño de control y la matriz `R1`–`R9` están en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md): **192 pruebas automatizadas** (33 de Etapa 1 y 159 de Etapa 2). Este documento no las reproduce.

Como registro histórico de las verificaciones reales del warehouse: la carga inicial dejó `61 425` citas con catálogo persistente y `PartitionFilters` visible; un lote con cancelación, traslado de mes y reprogramación bloqueó lecturas durante la falla y recuperó a `61 426` citas; los cuatro indicadores se conciliaron en el conjunto de control; `CA7` pasó con 12 pruebas contra Superset vivo y 31 auditorías unitarias; y `R7` se verificó con 8 pruebas más un recorrido real PostgreSQL → DAG → Beeline. Estas cifras corresponden a corridas reales distintas; los resultados vigentes por requisito están en el informe de pruebas.

---

## 17. Operación y solución de problemas

| Situación | Acción |
|---|---|
| Reprocesar un lote | Pasar `batch_id` en `--conf` |
| Solo cambiar el periodo de indicadores | Pasar `periodo_desde` / `periodo_hasta` |
| Quedó `publishing.json` tras una falla | El DAG detecta `recuperar` y `cargar` llama a `finish()` |
| El warehouse apunta a otra generación | `register()` falla con un mensaje explícito; no se mezclan warehouses |
| Superset devuelve 503 | Hay una publicación en curso; esperar a que termine el lock |
| El esquema `medicitas_olap` aún no aparece en Superset | El bootstrap reintenta en segundo plano; revisar `SUPERSET_BOOTSTRAP_RETRIES` |
| Ver métricas | `tail -n 5 analytics/metrics/dag_runs.jsonl` |
| Ver rechazos | `docker compose exec -T airflow ls -R /opt/warehouse/rejects` |
| Reinicio persistente (CA1) | `./scripts/verify-persistence.sh` (reinicia metastore → Thrift → Superset) |
| Recorrido completo | `./scripts/olap-e2e.sh` (modifica el OLTP de prueba) |

---

## 18. Decisiones de diseño y referencias

### 18.1 ¿Por qué se eliminó `analytics-postgres`?

El contenedor `analytics-postgres` existió para dar un backend PostgreSQL al metastore y un metadata DB a Superset. Se eliminó por decisión del proyecto: la arquitectura OLAP debía apoyarse en la **zona persistente compartida** (`olap_data`) y no en una segunda base relacional.

| Antes | Ahora |
|---|---|
| Metastore sobre PostgreSQL 16 en `analytics-db` | Metastore con **Derby embebido** en `analytics/metastore/`, un único proceso accede por Thrift |
| Metadatos de Superset en base `superset` | SQLite en `superset_home/superset.db` |
| Contenedor `analytics-postgres`, volumen `analytics_postgres_data`, puerto `5433`, script `db/analytics-init` | Eliminados |
| `ANALYTICS_PG_*`, `HIVE_METASTORE_DB`, `SUPERSET_DB*` | Eliminados del `.env`, `.env.example` y del compose |

El driver JDBC de PostgreSQL 42.7.4 que se descargaba en el Dockerfile de Hive ya no hace falta: Derby viene en la distribución de Hive, así que también se eliminó `analytics/hive/Dockerfile.hive` y el metastore usa la imagen oficial.

> Consecuencia operativa: el catálogo Derby es de un solo escritor (el proceso metastore), lo cual es suficiente porque Spark y Superset hablan con él por Thrift. `docker compose down -v` borra `olap_data` (raw y curated) pero **no** borra los bind mounts `analytics/metastore` ni `analytics/warehouse`.

### 18.2 Dockerfile propio de Superset

La imagen de **producción** `apache/superset:4.1.1` solo trae `/usr/bin/run-server.sh`: no incluye `docker-init.sh` ni `docker-bootstrap.sh` (pertenecen al target `dev`) y no trae driver para Spark SQL. `analytics/images/superset/Dockerfile`:

- instala `pyhive`, `thrift`, `pure-sasl` y `thrift-sasl` (con `--no-deps` para no compilar la extensión C de `sasl`, que requiere `g++` y no está en la imagen);
- copia `superset-entrypoint.sh`, que corre `superset db upgrade`, crea el admin con `ADMIN_PASSWORD`, ejecuta `superset init`, importa `tablero-superset.zip` y ejecuta `bootstrap_superset.py` antes de arrancar gunicorn.

Alternativa descartada: instalar los pip desde `command:` en el compose (reinstala en cada arranque y depende de red).

### 18.3 Dockerfile propio de Airflow

La imagen oficial `apache/airflow:3.4.0-python3.12` no trae Java ni el provider de Spark, así que no puede ejecutar PySpark. `analytics/images/airflow/Dockerfile`:

- instala `openjdk-21-jre-headless` (Debian trixie, base de Airflow 3.4, ya no trae Java 17; Spark 3.5.1+ soporta Java 21);
- instala `apache-airflow-providers-apache-spark==5.3.2` y `pyspark==3.5.10`, mismos números que el clúster;
- define el stage adicional `olap-tests` (con `pytest==8.3.5` y migración SQLite temporal) para correr las 159 pruebas OLAP unificadas;
- copia `airflow-entrypoint.sh`.

El entrypoint es necesario porque Airflow 3 usa **SimpleAuthManager**: el usuario se define con `simple_auth_manager_users`, pero la contraseña se lee de un archivo JSON escrito desde `AIRFLOW_ADMIN_PASSWORD`. Se usa `entrypoint:` en el compose (no `command:`) porque el entrypoint oficial siempre antepone `airflow` al comando. El contenedor corre como `root` porque el usuario por defecto (`50000`) no puede crear directorios en `olap_data`, donde el DAG escribe `curated/`.

### 18.4 Evolución respecto al plan inicial de diez pasos

| Tarea del plan | Estado actual |
|---|---|
| 1. Dependencias y escritor único de estado | Igual, más el parámetro `confirmed_at` para guardar la hora real de publicación |
| 2. `validate/` puro, sin Spark | Igual |
| 3. Rechazos | Igual, salvo la etiqueta de la regla de `cambio_seq` duplicado (entidad `citas`) |
| 4. Generación separada | Igual; `load/publish.py` además refresca vistas y reescribe `ultima_carga` |
| 5. Esqueleto del DAG | Igual; `extraer` añadió `pipeline.lock` y `verificar` añadió poda por `mes_atencion` |
| 6. Transform + load | Igual; `finish()` actualiza vistas y `publish()` repara vistas en lotes `ya_aplicado` sin `profesional_etiqueta` |
| 7. Verify + observabilidad | Igual; el JSONL se probó con una corrida sintética completa |
| 8. Tests E2-4/E2-5 | Conservados y ampliados con contratos/estado y reglas granulares |
| 9. Tests E2-6 | Conservados dentro de la suite unificada de 159 pruebas |
| 10. E2E + docs + retiro del heredado | DAG heredado eliminado y documentación alineada a 192 pruebas |

Cambios posteriores relevantes:

1. **Ejecución Spark dentro de Airflow**: el plan planteaba `spark://spark-master:7077`; Compose fija `SPARK_MASTER_URL=local[2]` para `airflow`. `spark.py` conserva el clúster como valor por defecto para otros contextos.
2. **`finish()` hace más trabajo**: refresca vistas (`refresh_indicator_views()`) y escribe `ultima_carga` con `datetime.now(timezone.utc)`.
3. **`mark_batch_applied()` tiene `confirmed_at`**: el `updated_at_utc` del estado warehouse refleja la hora real de publicación.
4. **`v_citas` tiene columnas nuevas**: `id_profesional`, `id_servicio`, `clinica_etiqueta` y `profesional_etiqueta`.
5. **SCD tipo 2 en `dim_profesional`**: no estaba en el plan de diez pasos; se añadió después.
6. **Superset automatizado y CA7**: bootstrap de roles, RLS, RBAC, `NullCache` y 12 pruebas de aislamiento.
7. **Benchmark E2-12**: generador reproducible y poda estática en `indicadores.sql` y `verificar`.
8. **Conjunto pequeño de control CA3–CA6/R7**: 11 citas válidas, cuatro escenarios, recuperación con `fail_after=1`.
9. **Suite unificada**: un solo target `olap-tests` agrupa las 159 pruebas OLAP; las 33 de C# siguen en `tests`.

### 18.5 Referencias

- [Informe de pruebas único — RF, I, E2, CA y R](INFORME_PRUEBAS.md)
- [Comandos generales de arranque, verificación y persistencia](COMANDOS.md)
- [Configuración general y decisiones del servicio](CONFIGURACION_Y_DESISIONES.md)
- [Arquitectura general del repositorio](../README.md#3-parte-olap)
- [Dibujo editable de la arquitectura](../diagramas/etapa2-arquitectura.excalidraw)
