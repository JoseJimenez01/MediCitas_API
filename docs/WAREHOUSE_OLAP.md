# Warehouse e indicadores OLAP (E2-7 a E2-9)

## Ejecución

Aplica los archivos en la raíz de MediCitas. Si falta `.env`, créalo a partir de `.env.example`. Todo el stack —incluido el gate de Thrift, la configuración de Superset y el volumen `olap_publication`— está en un único `docker-compose.yml`; el extractor y el publicador están tras el perfil `olap` y comparten el bloqueo del estado.

```sh
docker compose up -d --build
docker compose --profile olap run --build --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
```

La inicialización de Superset —incluyendo migraciones, usuario evaluador `admin`, importación del dashboard `tablero-superset.zip`, cuentas/roles restringidos por clínica (`clinica1`..`clinica6`) y reglas RLS— se ejecuta automáticamente al arrancar el contenedor `superset` mediante `analytics/images/superset/entrypoint.sh` y `analytics/superset/bootstrap_superset.py`. El import del dashboard no es fatal: `bootstrap_superset.py` se ejecuta **en segundo plano**, reimporta el dashboard y reintenta hasta que el esquema `medicitas_olap` existe. Superset sirve `/health` desde el primer arranque y aplica roles, RLS y RBAC solos en cuanto se carga el primer lote; por eso `docker compose up -d --build` deja la pila operativa sin pasos manuales. `scripts/test.sh` carga el warehouse antes de ejecutar los tests que dependen del dashboard. Si necesitas re-importar manualmente tras editar el zip:

```sh
docker compose exec -T superset superset import-dashboards -p /opt/medicitas/superset/dashboards/tablero-superset.zip -u admin
docker compose exec -T superset python /opt/medicitas/superset/bootstrap_superset.py
```

Si ya existe un histórico crudo completo, omite la extracción e indica su ID al publicador. Aplica un incremento después de modificar citas sintéticas.

```sh
docker compose --profile olap run --rm olap-extractor --mode incremental --batch-id incremento-01
docker compose --profile olap run --rm warehouse --batch incremento-01
```

El DAG `medicitas_olap` realiza estas mismas operaciones de forma orquestada:
`extraer → validar → transformar_spark → cargar → verificar`. Puede dispararse con
`--conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'`
y deja un registro por ejecución en `analytics/metrics/dag_runs.jsonl` (ver
[`OLAP.md`](OLAP.md)). El contrato vigente es el [lote crudo 1.0.0](EXTRACCION_OLAP.md),
con cuatro Parquet, `_MANIFEST.json` y `state/watermarks.json` en `olap_data`. El extractor
lee el OLTP `bd`. El catálogo Hive es Derby embebido en `analytics/metastore/` (no existe
`analytics-db`); los metadatos de Superset viven en `superset_home`. Los datos analíticos
viven en `analytics/warehouse`, montado como `/opt/warehouse`.

## Modelo dimensional

`medicitas_olap.fact_cita` conserva el último estado de cada `(id_clinica, id_cita)`, su versión, secuencia, cita de origen y fechas UTC de creación, atención programada, fin y actualización. La anticipación es la diferencia en horas entre creación y atención. `mes_atencion` usa el calendario local de la clínica y permite consultar o reconstruir meses completos con un número moderado de particiones.

| Dimensión | Clave sustituta | Origen y atributos |
|---|---|---|
| Clínica | `C:<clínica>` | ID de clínica, nombre, identificador y zona horaria. |
| Profesional (SCD tipo 2) | `P:<clínica>:<profesional>:v<version_dim>` | IDs de clínica y profesional, nombre, especialidad (`id_especialidad`, `especialidad`), `activo`, `actualizado_utc`, `version_dim`, `vigente_desde`, `vigente_hasta` y `es_actual`. |
| Servicio | `S:<clínica>:<servicio>` | IDs de clínica y servicio, nombre, especialidad y duración. |
| Fecha | `YYYYMMDD` | Fecha local, año, mes y día. El hecho la referencia para creación y atención. |

Spark verifica hashes, columnas, conteos, claves únicas, campos obligatorios y referencias antes de publicar. Las filas que incumplen una regla se escriben en `/opt/warehouse/rejects/<lote>/` con `regla`, `motivo_rechazo`, `entidad`, `batch_id` y marca de tiempo; el pipeline continúa con las válidas y reporta `leídos/válidos/rechazados` en las métricas. Las dimensiones pequeñas mantienen sus claves al refrescar los atributos disponibles; en `dim_profesional` la reconstrucción completa preserva todas las versiones históricas cerradas y sus claves sustitutas. Las tablas y vistas se consultan por nombre desde una sesión nueva gracias al catálogo Hive.

**Política para dimensiones aún no disponibles:** si en el corte una cita referencia una clínica, profesional o servicio que no existe en el lote, no se inventa una clave sustituta ni se publica un hecho huérfano. La fila se envía a cuarentena con la regla `fk_clinica`, `fk_profesional` o `fk_servicio` y podrá reprocesarse en un lote posterior cuando la dimensión aparezca. Si un profesional cambia de especialidad, se cierra la versión vigente y se abre una nueva; si solo cambia el estado de una cita, esta conserva su `profesional_sk` histórico.

### Dimensión histórica `dim_profesional` (SCD tipo 2)

Para conservar la especialidad histórica de cada profesional sin alterar hechos pasados (módulo obligatorio para grupos de tres), `medicitas_olap.dim_profesional` implementa Slowly Changing Dimension tipo 2:

- **Clave de negocio y clave sustituta estable**: cada versión de `(id_clinica, id_profesional)` recibe `version_dim` incremental (`1, 2, ...`) y clave sustituta determinista `P:<id_clinica>:<id_profesional>:v<version_dim>`. Reconstruir el Parquet completo de la dimensión en cargas incrementales nunca regenera ni modifica claves de versiones anteriores.
- **Atributos rastreados**: `profesional`, `id_especialidad`, `especialidad` y `activo`. Repetir un lote o actualizar `actualizado_utc` sin cambios en estos atributos es idempotente y no crea una nueva versión.
- **Intervalos de vigencia sin solapes**: cada versión usa el intervalo semiabierto `[vigente_desde, vigente_hasta)` en UTC. La versión inicial (`version_dim = 1`) nace en `1900-01-01 00:00:00` para cubrir todo el histórico inicial y las versiones abiertas usan `vigente_hasta = 9999-12-31 23:59:59` con `es_actual = true`. Al detectarse un cambio, la versión activa se cierra exactamente en `actualizado_utc` (`es_actual = false`) y la nueva versión abre en ese mismo instante (`es_actual = true`), garantizando contigüidad sin huecos ni solapes. Antes de escribir la generación, `validate_scd2_profesional()` verifica unicidad de `profesional_sk`, una única versión actual por profesional, `vigente_desde < vigente_hasta` y cero solapamientos.
- **Instante de negocio y estabilidad ante cambios de estado**: las citas nuevas se asocian a `dim_profesional` mediante el instante de negocio `creada_utc` (`creada_utc >= vigente_desde AND creada_utc < vigente_hasta`). Las citas ya existentes en `fact_cita` que reciben actualizaciones de estado (`reservada → atendida`, `cancelada`, `ausente` o `reprogramada`) preservan explícitamente su `profesional_sk` previo (`COALESCE(prev.profesional_sk, resolved_sk)`), por lo que un cambio de estado posterior nunca las desplaza a la versión vigente actual. En una reprogramación, la nueva cita sucesora tiene su propia `creada_utc` y se asocia a la vigencia correspondiente a su creación.
- **Límite declarado sobre correcciones retroactivas**: el extractor OLAP lee el estado vigente de `v_olap_profesionales` al momento de cada corte y no un registro de auditoría de cambios intermedios del OLTP. En consecuencia: (1) si un profesional cambia de especialidad más de una vez entre dos extracciones consecutivas, solo se observa el estado final del corte; (2) si en el OLTP se edita retroactivamente la especialidad o `actualizado_en` con una fecha anterior a citas ya publicadas en lotes previos, los hechos previamente publicados conservan su `profesional_sk` histórico y no se reasocian retroactivamente salvo mediante una recarga histórica completa planificada.

## Publicación y recuperación

1. El publicador compara el corte del lote con el último corte aplicado. Rechaza los huecos y conserva la versión mayor por cita. Una reprogramación conserva el registro original y el vínculo de la sucesora. Repetir un lote devuelve `ya_aplicado` con cero cambios.
2. Prepara y valida una generación Parquet separada. Si una cita cambia de mes, reconstruye tanto la partición anterior como la nueva. Conserva las demás ubicaciones de hechos: un incremento nunca recarga toda la base analítica. Sin rechazos, el total de hechos debe igualar el total del manifiesto; con rechazos, `válidos ≤ total` y la diferencia se reporta en las métricas de la ejecución.
3. Registra las operaciones pendientes y completadas en `publishing.json`, dentro del volumen `olap_publication`. Cierra las consultas nuevas, espera las sesiones Thrift en curso hasta 180 segundos y actualiza las ubicaciones del catálogo. Después valida los conteos y la marca de última carga, confirma `warehouse` en el estado y retira el diario. El OLTP sigue disponible.
4. Para simular una interrupción, agrega `--fail-after-partitions 1` al primer intento de publicar un lote nuevo con cambios. Thrift cierra la conexión y Superset devuelve HTTP 503 en solicitudes de datos. Ejecuta la recuperación y actualiza el tablero.

```sh
docker compose --profile olap run --rm warehouse --recover
```

## Consultas, dashboard y aislamiento (E2-9 y E2-10)

Usa el [dashboard](http://localhost:8088/superset/dashboard/medicitas-olap/) con el usuario evaluador `admin` (contraseña `SUPERSET_ADMIN_PASSWORD`) o con las cuentas restringidas por clínica `clinica1`..`clinica6` (contraseña `SUPERSET_CLINIC_PASSWORD`). Filtra por clínica y periodo de atención. Aplica los desgloses por profesional o servicio según el gráfico. La última carga muestra el ID y la hora UTC de publicación. La caché de datos (`DATA_CACHE_CONFIG`), la caché general (`CACHE_CONFIG`) y los resultados asíncronos están deshabilitados (`NullCache` + encabezado `Cache-Control: no-store`).

### Política de aislamiento en Superset (E2-10 / CA7)

- **Roles de mínimo privilegio por clínica (`Clinica_1`..`Clinica_6`)**: cada cuenta `clinica<id>` tiene asignado exclusivamente el rol `Clinica_<id>`. El rol concede lectura del dashboard `medicitas-olap`, de sus gráficos y `datasource_access` únicamente sobre `v_citas` y `v_ultima_carga`. Excluye explícitamente SQL Lab, acceso a nivel de base de datos/tablas base (`fact_cita`, `dim_*`) y cualquier permiso de escritura sobre datasets, reglas RLS, conexiones, gráficos o dashboards.
- **Seguridad por filas (RLS)**: las reglas `rls_clinica_<id>` (`filter_type = Regular`, cláusula `id_clinica = <id>`) se aplican automáticamente sobre todos los datasets expuestos que contienen la columna `id_clinica` (`v_citas`). `v_ultima_carga` contiene únicamente la marca global de frescura del warehouse (`lote`, `actualizado_utc`), sin datos de clínicas ni pacientes.
- **Aislamiento de dashboards (`DASHBOARD_RBAC = True`)**: el acceso a cada dashboard se gobierna por roles explícitos; una cuenta de clínica no puede consultar dashboards restringidos a otra clínica ni al administrador.
- **Verificación automatizada (`CA7`)**: `analytics/tests/test_superset_isolation_ca7.py` valida el aprovisionamiento automático, el aislamiento de gráficos y datasets, los intentos de manipulación de filtros y cláusulas `WHERE`, la ausencia de fugas por caché entre clínicas, el rechazo (`403`) en SQL Lab y edición de objetos, y el bloqueo de dashboards ajenos:

```sh
docker compose exec -T \
  -e SUPERSET_BASE_URL=http://superset:8088 \
  -e SUPERSET_ADMIN_PASSWORD=admin \
  -e SUPERSET_CLINIC_PASSWORD=MediCitasOlap123! \
  airflow python /opt/medicitas/tests/test_superset_isolation_ca7.py -v
```

| Indicador | Fórmula |
|---|---|
| Citas por estado y periodo | Conteo de citas, con `reprogramada` como estado independiente. |
| Ausentismo | `100 × ausentes / (atendidas + ausentes)`. |
| Cancelación | `100 × canceladas / (reservadas + atendidas + ausentes + canceladas)`. |
| Anticipación | Promedio de horas entre creación y atención para citas cuyo estado final es distinto de `reprogramada`. Una cita sucesora usa su propia fecha de creación. |

Un denominador vacío devuelve `NULL`. El extremo superior del periodo es exclusivo en las consultas SQL.

```sh
docker compose exec -T spark-thrift-server /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000/medicitas_olap -n hive --hivevar clinica=1 --hivevar desde=2026-10-01 --hivevar hasta=2026-11-01 -f /opt/medicitas/sql/indicadores.sql
```

## Verificación

| Requisito | Evidencia |
|---|---|
| E2-7 | Carga de 61 425 citas, catálogo persistente y filtro de mes visible en `PartitionFilters`. |
| E2-8 | Cancelación, traslado de mes y reprogramación en un lote de cuatro cambios. Bloqueo de lecturas durante la falla, recuperación a 61 426 citas, repetición sin cambios, rechazo de huecos y protección contra versiones anteriores. |
| E2-9 | Cuatro indicadores conciliados en el conjunto de control (incluyendo periodo vacío y denominadores nulos), marca de última carga en Superset y validación de los 5 gráficos con `Cache-Control: no-store`. |
| E2-10 / CA7 | 12 pruebas de integración contra Superset vivo (`clinica1`/`clinica2`/`clinica3` vs `admin`, manipulación de filtros/`WHERE`, `403` en SQL Lab y edición/`DELETE`, aislamiento de dashboard privado) + 31 auditorías unitarias de permisos y configuración. |
| R7 (SCD2) | 8 pruebas unitarias (`test_scd2_profesional.py`) + recorrido real PostgreSQL → DAG → Beeline confirmando `P:1:1:v1` (`Medicina General`, `1,258` citas) y `P:1:1:v2` (`Cardiologia`, `1` cita) con intervalos contiguos sin solape. |

El stack completo en Docker Compose (10 servicios `Healthy`: PostgreSQL 16, Redis 7.4, Keycloak 26.0.8, API .NET 8, Hive Metastore 3.1.3, Spark 3.5.10 + Thrift Server, Superset 4.1.1 y Airflow 3.4.0) fue validado de extremo a extremo junto con las **192 pruebas automatizadas** (`./scripts/test.sh`).
