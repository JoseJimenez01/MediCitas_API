# Warehouse e indicadores OLAP (E2-7 a E2-9)

## Ejecución

Aplica los archivos en la raíz de MediCitas. Si falta `.env`, créalo a partir de `.env.example`. Todo el stack —incluido el gate de Thrift, la configuración de Superset y el volumen `olap_publication`— está en un único `docker-compose.yml`; el extractor y el publicador están tras el perfil `olap` y comparten el bloqueo del estado.

```sh
docker compose up -d --build
docker compose --profile olap run --build --rm olap-extractor --mode initial --batch-id historico-01
docker compose --profile olap run --rm warehouse --batch historico-01
docker compose exec -T superset superset import-dashboards -p /opt/medicitas/superset/dashboards/tablero-superset.zip -u admin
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
| Profesional | `P:<clínica>:<profesional>` | IDs de clínica y profesional, nombre, especialidad, actividad y actualización. |
| Servicio | `S:<clínica>:<servicio>` | IDs de clínica y servicio, nombre, especialidad y duración. |
| Fecha | `YYYYMMDD` | Fecha local, año, mes y día. El hecho la referencia para creación y atención. |

Spark verifica hashes, columnas, conteos, claves únicas, campos obligatorios y referencias antes de publicar. Las filas que incumplen una regla se escriben en `/opt/warehouse/rejects/<lote>/` con `regla`, `motivo_rechazo`, `entidad`, `batch_id` y marca de tiempo; el pipeline continúa con las válidas y reporta `leídos/válidos/rechazados`. Una dimensión faltante deja de ser un error silencioso: se cuarentena y se explica en las métricas. Las dimensiones pequeñas mantienen sus claves al refrescar los atributos disponibles. Las tablas y vistas se consultan por nombre desde una sesión nueva gracias al catálogo Hive.

## Publicación y recuperación

1. El publicador compara el corte del lote con el último corte aplicado. Rechaza los huecos y conserva la versión mayor por cita. Una reprogramación conserva el registro original y el vínculo de la sucesora. Repetir un lote devuelve `ya_aplicado` con cero cambios.
2. Prepara y valida una generación Parquet separada. Si una cita cambia de mes, reconstruye tanto la partición anterior como la nueva. Conserva las demás ubicaciones de hechos: un incremento nunca recarga toda la base analítica. Sin rechazos, el total de hechos debe igualar el total del manifiesto; con rechazos, `válidos ≤ total` y la diferencia se reporta en las métricas de la ejecución.
3. Registra las operaciones pendientes y completadas en `publishing.json`, dentro del volumen `olap_publication`. Cierra las consultas nuevas, espera las sesiones Thrift en curso hasta 180 segundos y actualiza las ubicaciones del catálogo. Después valida los conteos y la marca de última carga, confirma `warehouse` en el estado y retira el diario. El OLTP sigue disponible.
4. Para simular una interrupción, agrega `--fail-after-partitions 1` al primer intento de publicar un lote nuevo con cambios. Thrift cierra la conexión y Superset devuelve HTTP 503 en solicitudes de datos. Ejecuta la recuperación y actualiza el tablero.

```sh
docker compose --profile olap run --rm warehouse --recover
```

## Consultas y dashboard

Usa el [dashboard](http://localhost:8088/superset/dashboard/medicitas-olap/) con el usuario evaluador. Filtra por clínica y periodo de atención. Aplica los desgloses por profesional o servicio según el gráfico. La última carga muestra el ID y la hora UTC de publicación. La caché de datos y los resultados asíncronos de Superset están deshabilitados. Las reglas de acceso por clínica corresponden a E2-10.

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
| E2-9 | Cuatro indicadores conciliados contra PostgreSQL, marca de última carga en Superset y verificación de filtros, periodo vacío y denominador nulo. |

Se validó el Compose combinado. PostgreSQL 16.11, Hive Metastore 3.1.3, Spark y Thrift 3.5.10, y Superset 4.1.1 corrieron como procesos locales. Queda pendiente verificar el arranque y los montajes en Docker Desktop.
