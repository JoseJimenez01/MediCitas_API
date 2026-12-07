# Informe de implementación del DAG `medicitas_olap`

Este documento describe **cómo quedó implementado** el pipeline orquestado por Airflow,
qué decisiones se tomaron durante el plan de diez pasos y **qué partes ya no son
iguales** al código original de ese plan por los cambios posteriores del repositorio.

La fuente de verdad es el código: `analytics/dags/medicitas_olap.py`, los módulos de
`analytics/pipelines/` y `docker-compose.yml`. Los documentos generales están en
[`OLAP.md`](OLAP.md), [`EXTRACCION_OLAP.md`](EXTRACCION_OLAP.md) y
[`WAREHOUSE_OLAP.md`](WAREHOUSE_OLAP.md).

---

## 1.Estado actual

- DAG único: **`medicitas_olap`**, con cinco tareas encadenadas:
  `extraer → validar → transformar_spark → cargar → verificar`.
- Extracción, validación, generación Spark, publicación y verificación están cableadas;
  no hay tareas `paso_through`.
- Cada ejecución escribe una línea en `analytics/metrics/dag_runs.jsonl` con cantidades,
  tiempos, indicadores, periodo y parámetros.
- Se admiten ejecución programada y manual; un lote o periodo se reprocesa por `conf`,
  sin editar código.
- Las pruebas OLAP se ampliaron a 159 y, con las 33 de .NET, el proyecto declara
  192 pruebas automatizadas; la imagen `medicitas-olap-tests` ejecuta la suite OLAP
  unificada.

> Nota operativa: en la última revisión estática `docker compose config -q` y la
> compilación de los 45 archivos Python de `analytics/` pasaron. La suite no se
> ejecutó en esa sesión porque Docker Desktop estaba apagado.

---

## 2. Arquitectura de tareas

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

Cada tarea usa `_timed()` para acumular `inicio`, `fin` y `duracion_s` en la clave
`tiempos`; el diccionario viaja por XCom de tarea en tarea y `verificar` lo vuelca al
registro JSONL.

### 2.1. `extraer`

- Si `params.batch_id` no está vacío: no extrae; devuelve `modo="reproceso"` y
  `omitido=True` para que el resto del DAG trabaje sobre ese lote.
- Si está vacío:
  - `initialize_locks(CONTROL_DIR)` y `with lock(CONTROL_DIR / "pipeline.lock")`.
  - `load_state(OLAP_DATA_DIR)` para decidir `modo`: `initial` si
    `extraction.initial_cutoff_seq` es `None`, si no `incremental`. El valor `auto`
    resuelve ese modo; también se puede forzar `initial` o `incremental`.
  - `run_extraction(mode=modo)` (en el mismo proceso de Airflow) devuelve el
    `batch_id` y los conteos por entidad.

La decisión de **llamar a la extracción desde el DAG** se tomó en el plan original;
por eso la imagen de Airflow instala `psycopg` y `pyarrow` desde
`analytics/pipelines/requirements.txt`.

### 2.2. `validar`

- `load_manifest(OLAP_RAW_DIR, batch_id)` comprueba el patrón del ID, que el
  manifiesto exista, `status="COMPLETE"`, identidad del lote, `schema_version=1.0.0`,
  modo `initial`/`incremental` y `0 <= from <= to` (con `from=0` en histórico).
- `validate_batch_directory(directory)` revalida los cuatro Parquet contra SHA-256,
  esquema y conteos del manifiesto.
- `classify_batch(state, manifest, batch_id, checksum)` devuelve una de cuatro
  acciones: `inicial`, `incremental`, `ya_aplicado` u `obsoleto`, según corte
  confirmado, lote ya aplicado con el mismo digest, existencia de histórico, huecos
  (`from > last_applied_cambio_seq`) y cortes obsoletos.

### 2.3. `transformar_spark`

- Si existe `CONTROL_DIR/publishing.json`, no regenera: marca `recuperar=True` para
  que `cargar` reanude el diario.
- Si la decisión es `ya_aplicado` u `obsoleto`, no abre Spark. En `obsoleto` llama a
  `document_batch(..., obsolete=True)` para registrar el lote sin revertir el corte.
- Para `inicial`: `prepare()` genera el snapshot en
  `WAREHOUSE_DIR/medicitas_e2_initial`.
- Para `incremental`: `stage_incremental()` genera una nueva generación Parquet y
  devuelve `entries` con las ubicaciones a publicar.
- Escribe el diario con `journal_info()` ampliado con `entries`, `expected`,
  `applied_rows` y `metrics`.
- Las filas rechazadas se guardan en `REJECTS_DIR/<batch_id>/` con `entidad`, `regla`,
  `motivo_rechazo`, `batch_id` y `rechazado_en_utc`; el pipeline continúa con las
  válidas y ajusta la reconciliación.

### 2.4. `cargar`

- Solo actúa si la transformación terminó en `generado` o `recuperar`.
- Lee el journal de `control/publishing.json` y llama a
  `finish(spark, WAREHOUSE_DIR, CONTROL_DIR, state_path, journal, fail_after=0)`.
- `finish()` mantiene `queries.lock`, aplica `ALTER TABLE ... SET LOCATION`, valida
  conteos de `fact_cita`/`v_citas`, actualiza `ultima_carga` con la hora real de
  publicación, registra el lote y elimina el diario.

### 2.5. `verificar`

- Valida que `periodo_desde` y `periodo_hasta` sean `YYYY-MM-DD`.
- Construye un filtro sobre `v_citas` con **poda de particiones** por `mes_atencion`
  y filtro exacto por `fecha_atencion` (extremo superior exclusivo).
- Calcula: total de citas, ausentismo, cancelación, anticipación media y
  `ultima_carga.lote`.
- Escribe el registro JSONL y devuelve el resultado final.

---

## 3. Parámetros y controles de ejecución

`@dag` define:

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

---

## 4.Contratos de datos y rutas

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
- Montajes: `dags`, `pipelines`, `benchmark`, `metrics`, `sql`, `superset`, `tests`,
  `warehouse`, `olap_data` y `olap_publication`.

`analytics/pipelines/spark.py::build_session()` usa esos valores y permite
`MEDICITAS_DERBY_DIR` para un metastore aislado en pruebas. Las tareas crean y
cierran su propia sesión Spark (`try/finally`).

---

## 5. Seccionado de tareas

| Tarea | Qué se implementó | Situación actual |
|---|---|---|
| 1. Dependencias y escritor único de estado | Requirements compartidos; `mark_batch_applied()` pasó a ser el único escritor; `document_batch()` delega en él | Igual, **más** el parámetro `confirmed_at` añadido después para guardar la hora real de publicación |
| 2. `validate/` | `load_manifest()`, `classify_batch()` y `journal_info()` puras, sin Spark | Igual |
| 3. Rechazos | `RejectCollector`, `build_metrics()`, reglas que desvían filas en vez de lanzar excepción | Igual, salvo un cambio de etiqueta: la regla de `cambio_seq` duplicado usa entidad `citas` en vez de `secuencia de citas` |
| 4. Generación separada | `transform/generation.py` con `prepare()`, `stage_incremental()`, `sync_snapshot()` | Igual; `load/publish.py` además llama a `refresh_indicator_views()` y reescribe `ultima_carga` con `confirmed_at` |
| 5. Esqueleto del DAG | 5 tareas, parámetros, reintentos, `max_active_runs=1`, `@hourly` | Igual; `extraer` añadió `pipeline.lock` y `verificar` añadió poda por `mes_atencion` |
| 6. Transform + load | Journal, XCom, `finish()` y recuperación | Igual; `finish()` ahora actualiza vistas y marca de publicación, y `publish()` repara vistas en lotes `ya_aplicado` que no tienen `profesional_etiqueta` |
| 7. Verify + observabilidad | JSONL de métricas con conteos, tiempos e indicadores | Igual; el JSONL se probó con una corrida sintética completa |
| 8. Tests E2-4/E2-5 | Lotes sintéticos, dedup inter-ejecución, rechazos, zonas horarias, sin pandas | Se conservan y se ampliaron con `test_extract_contracts_and_state.py` y `test_transform_rules_spark.py` |
| 9. Tests E2-6 | DagBag, fallos, reintentos, métricas | Se conservan; ahora forman parte de la suite unificada de 159 pruebas OLAP |
| 10. E2E + docs + retiro del heredado | `scripts/olap-e2e.sh`, trazabilidad, DAG heredado eliminado | Igual; la documentación se limpió después de conflictos de merge y se alineó a 192 pruebas |

### 5.1. Lo que ha cambiado

1. **Ejecución Spark dentro de Airflow**: el plan planteaba `spark://spark-master:7077`;
   `docker-compose.yml` fija `SPARK_MASTER_URL=local[2]` para el servicio `airflow`.
   `spark.py` conserva el clúster como valor por defecto para otros contextos.
2. **`finish()` hace más trabajo**: antes solo cambiaba ubicaciones y validaba;
   ahora refresca vistas (`refresh_indicator_views()`) y escribe `ultima_carga` con
   `datetime.now(timezone.utc)` para que la hora mostrada sea la de publicación.
3. **`mark_batch_applied()` tiene `confirmed_at`**: el `updated_at_utc` del estado
   warehouses refleja la hora de publicación real, no `utc_now_iso()` al registrar.
4. **`v_citas` tiene columnas nuevas**: `id_profesional`, `id_servicio`,
   `clinica_etiqueta` y `profesional_etiqueta`; `indicadores.sql` agrupa por IDs para
   no mezclar profesionales con el mismo nombre, y `bootstrap_superset.py` reescribe
   los `groupby` de los gráficos.
5. **SCD tipo 2 en `dim_profesional`**: no estaba en el plan de diez pasos; se añadió
   después con `version_dim`, `vigente_desde/hasta`, `es_actual` y asociación de
   hechos por `creada_utc`.
6. **Superset automatizado y CA7**: bootstrap de roles `Clinica_1..6`, RLS, RBAC,
   `NullCache` y `Cache-Control: no-store`; suite de aislamiento de 12 pruebas.
7. **Benchmark E2-12**: generador reproducible y poda estática de particiones
   aplicada tanto en `indicadores.sql` como en `verificar`.
8. **Conjunto pequeño de control CA3–CA6/R7**: 11 citas válidas, cuatro escenarios de
   indicadores, recuperación con `fail_after=1` y SCD2 verificado.
9. **Suite unificada**: ya no se ejecutan dos comandos separados en `scripts/test.sh`;
   el target `olap-tests` agrupa 159 pruebas OLAP en un único pytest y las 33 de C#
   siguen con el target `tests`.

---

## 6.Estado, idempotencia y recuperación

- `extraction` y `warehouse` son puntos de control independientes en
  `state/watermarks.json`. El primero solo avanza tras persistir y validar el lote
  crudo; el segundo se actualiza al publicar.
- `classify_batch()` evita huecos, duplicados y reversiones: exige corte confirmado,
  comprueba el digest del manifiesto y descarta cortes obsoletos.
- `publishing.json` es el diario de publicación: si existe tras una falla, el DAG no
  regenera; `cargar` llama a `finish()` con `fail_after=0` y completa las entradas
  pendientes.
- `queries.lock` bloquea nuevas lecturas en el gate de Thrift mientras se cambian
  ubicaciones; Superset devuelve 503 durante esa ventana.
- La inyección `--fail-after-partitions 1` sigue disponible en la CLI `warehouse` para
  probar la recuperación; el DAG usa `fail_after=0`.
- `trigger_rule="all_success"` (por defecto) impide que tareas dependientes aparezcan
  como exitosas si una anterior falló; `test_dag_failure.py` verifica este comportamiento.

---

## 7. Métricas de ejecución

`analytics/metrics/dag_runs.jsonl` guarda una línea por DagRun con:

```json
{
  "dag_run_id": "manual__...",
  "dag_id": "medicitas_olap",
  "batch_id": "...",
  "modo": "...",
  "estado": "aplicado",
  "inicio": "...", "fin": "...", "duracion_total_s": 0,
  "tareas": {"extraer": {...}, "validar": {...}, "transformar_spark": {...}, "cargar": {...}, "verificar": {...}},
  "metricas": {"leidos": {}, "validos": {}, "rechazados": {}, "aplicados": 0},
  "indicadores": {"citas": 0, "ausentismo_pct": null, "cancelacion_pct": null, "anticipacion_horas": null, "ultima_carga": "..."},
  "periodo": {"desde": "...", "hasta": "..."},
  "params": {"batch_id": "...", "modo": "...", "periodo_desde": "...", "periodo_hasta": "..."}
}
```

`observability.py::write_run_metric()` hace append con `fsync`; el archivo está en un
bind mount de `analytics/metrics`, por lo que sobrevive a `airflow_home`.

---

## 8. Pruebas

| Suite | Dónde | Cantidad |
|---|---|---|
| .NET xUnit Etapa 1 | `Project_MediCitas_API.Tests` | 33 |
| OLAP unificada | `analytics/tests/` vía target `olap-tests` | 159 |
| Total | `./scripts/test.sh` | 192 |

Dentro de las 159 OLAP:

- pytest sobre `olap-extractor` y la imagen `olap-tests`: extracción, contratos y
  estado, validación, observabilidad, transformación Spark, SCD2, Superset unitario,
  benchmark y CA7.
- `unittest`/pytest sobre Airflow: DagBag, fallo del DAG, generación, E2-4/E2-5,
  rechazos, control dataset.
- CA7 requiere Superset vivo; la imagen de pruebas se ejecuta con `--network host`.

Comandos:

```bash
./scripts/test.sh

# Solo OLAP, imagen autocontenida
docker build -f analytics/images/airflow/Dockerfile --target olap-tests \
  -t medicitas-olap-tests . \
  && docker run --rm --network host medicitas-olap-tests

# Vía Compose
docker compose -f docker-compose.yml -f docker-compose.tests.yml \
  --profile tests run --build --rm olap-tests
```

---

## 9. Operación y solución de problemas

| Situación | Acción |
|---|---|
| Reprocesar un lote | Pasar `batch_id` en `--conf` |
| Solo cambiar el periodo de indicadores | Pasar `periodo_desde`/`periodo_hasta` |
| Quedó `publishing.json` tras una falla | El DAG detecta `recuperar` y `cargar` llama a `finish()` |
| El warehouse apunta a otra generación | `register()` falla con un mensaje explícito; no se mezclan warehouses |
| Superset devuelve 503 | Hay una publicación en curso; esperar a que termine el lock |
| Ver métricas | `tail -n 5 analytics/metrics/dag_runs.jsonl` |
| Ver rechazos | `docker compose exec -T airflow ls -R /opt/warehouse/rejects` |
| Recorrido completo | `./scripts/olap-e2e.sh` (modifica el OLTP de prueba) |

---

## 10. Referencias

- [`OLAP.md`](OLAP.md) — visión general del pipeline.
- [`EXTRACCION_OLAP.md`](EXTRACCION_OLAP.md) — contrato de lote crudo y watermarks.
- [`WAREHOUSE_OLAP.md`](WAREHOUSE_OLAP.md) — modelo dimensional, SCD2, publicación y Superset.
- [`RENDIMIENTO_OLAP.md`](RENDIMIENTO_OLAP.md) — benchmark y poda de particiones.
- [`INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md) — matriz de 192 pruebas.
- [`README.md`](../README.md) — arquitectura general del servicio.
