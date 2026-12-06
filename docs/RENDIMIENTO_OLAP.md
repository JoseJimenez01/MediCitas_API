# Informe de optimización medida en Spark SQL (E2-12 / R6)

## 1. Objetivo y cuello de botella identificado

Las consultas analíticas de `analytics/sql/indicadores.sql` y del dashboard filtran siempre por clínica y periodo de atención (`fecha_atencion >= desde AND fecha_atencion < hasta`) a través de `dim_fecha`. Sin embargo, la tabla de hechos `fact_cita` está particionada en Parquet por `mes_atencion` (`YYYY-MM`).

Al inspeccionar el plan físico (`EXPLAIN FORMATTED`) de la consulta original (**Baseline**), se observa el cuello de botella:

- Sin línea `PartitionFilters:` en el nodo `Scan parquet` de `fact_cita`: Spark no deriva un filtro estático sobre `mes_atencion` a partir del predicado en `dim_fecha.fecha`, por lo que escanea **los 12 meses completos** (12 archivos Parquet, 600,000 filas) para calcular un solo mes.

**Modificación evaluada (Variante Optimizada)**: añadir el predicado equivalente sobre la columna de partición:

```sql
AND f.mes_atencion >= date_format(DATE '2026-10-01', 'yyyy-MM')
AND f.mes_atencion <= date_format(date_sub(DATE '2026-11-01', 1), 'yyyy-MM')
```

Para cualquier intervalo semiabierto `[desde, hasta)` con `desde < hasta`, este predicado es matemáticamente equivalente y permite que Catalyst aplique *Constant Folding* y **Partition Pruning estático**, reduciendo el escaneo a la partición del periodo (`1` de `12` meses, ~91.7 % menos archivos leídos) y manteniendo el filtro exacto por `d.fecha`.

---

## 2. Condiciones experimentales y conjunto reproducible

- **Comando reproducible**:
  ```sh
  docker compose exec -T airflow python -m benchmark.run_benchmark \
    --rows 600000 --seed 20261205 --clinics 4 \
    --months 12 --runs 5 --warmup 2 \
    --output-json /opt/medicitas/benchmark/results_e2_12.json \
    --output-md /opt/medicitas/benchmark/RENDIMIENTO_OLAP.md
  ```
- **Entorno medido** (constante para ambas variantes):
  - Sistema operativo: `Linux 7.3.7-2-cachyos-bore`
  - CPU / RAM del host: `16 vCPU` / `15.32 GiB`
  - Motor: Spark `3.5.10` (`local[2]`, `spark.sql.shuffle.partitions=8`), Python `3.12.16`
- **Dataset de rendimiento generado por código** (`analytics/benchmark/generate_dataset.py`):
  - Volumen: **600,000 citas** (`10.10 MiB` totales en Parquet), semilla determinista `20261205` (hash `xxhash64`).
  - Dimensiones: **4 clínicas**, **6 especialidades**, **48 profesionales** (incluyendo historial SCD tipo 2), **24 servicios**, **12 particiones mensuales** (`2026-01` a `2026-12`, `12` archivos Parquet en `fact_cita`).
  - Justificación del volumen: `600,000` citas representa aproximadamente 9× el volumen del seed operativo (`~61.7k` citas) distribuido a lo largo de un año completo, suficiente para que el costo de lectura/decodificación Parquet supere el overhead fijo de planificación de Spark en ejecución local sin requerir un clúster distribuido.
- **Consulta evaluada**: agregación conjunta de los cuatro indicadores (`total_citas`, `reprogramadas`, `ausentismo_pct`, `cancelacion_pct`, `anticipacion_horas`) por `(profesional, servicio)` para `id_clinica = 1` en `[2026-10-01, 2026-11-01)`.

---

## 3. Evidencia del plan físico (`EXPLAIN FORMATTED`)

### Baseline (sin `PartitionFilters` — escaneo completo de 12 meses)

```text
(1) Scan parquet 
Output [8]: [id_clinica#201, clinica_sk#206, profesional_sk#207, servicio_sk#208, fecha_atencion_sk#210, estado#215, anticipacion_horas#216, mes_atencion#217]
Batched: true
Location: InMemoryFileIndex [file:/tmp/medicitas_benchmark/fact_cita]
PushedFilters: [IsNotNull(id_clinica), EqualTo(id_clinica,1), IsNotNull(clinica_sk), IsNotNull(profesional_sk), IsNotNull(servicio_sk), IsNotNull(fecha_atencion_sk)]
ReadSchema: struct<id_clinica:int,clinica_sk:string,profesional_sk:string,servicio_sk:string,fecha_atencion_sk:int,estado:string,anticipacion_horas:double>

(2) Filter
```

### Optimizada (`PartitionFilters` activo sobre `mes_atencion` — poda a 1 mes)

```text
(1) Scan parquet 
Output [8]: [id_clinica#201, clinica_sk#206, profesional_sk#207, servicio_sk#208, fecha_atencion_sk#210, estado#215, anticipacion_horas#216, mes_atencion#217]
Batched: true
Location: InMemoryFileIndex [file:/tmp/medicitas_benchmark/fact_cita]
PartitionFilters: [isnotnull(mes_atencion#217), (mes_atencion#217 >= 2026-10), (mes_atencion#217 <= 2026-10)]
PushedFilters: [IsNotNull(id_clinica), EqualTo(id_clinica,1), IsNotNull(clinica_sk), IsNotNull(profesional_sk), IsNotNull(servicio_sk), IsNotNull(fecha_atencion_sk)]
ReadSchema: struct<id_clinica:int,clinica_sk:string,profesional_sk:string,servicio_sk:string,fecha_atencion_sk:int,estado:string,anticipacion_horas:double>

```

---

## 4. Resultados medidos y verificación de equivalencia

- **Verificación de equivalencia**: `True` (comparación programática fila por fila en todas las corridas con tolerancia `1e-9`; `72` combinaciones `(profesional, servicio)` y `12,619` citas filtradas idénticas en ambas variantes).
- **Calentamiento (descartado de la tabla de estadísticas)**:
  - Baseline warmup: `[1799.99, 688.42]` ms
  - Optimizada warmup: `[723.03, 516.61]` ms

### Tiempos individuales (corridas alternadas A/B con `clearCache()` entre ejecuciones)

| Variante | Corrida 1 (ms) | Corrida 2 (ms) | Corrida 3 (ms) | Corrida 4 (ms) | Corrida 5 (ms) |
|---|---: | ---: | ---: | ---: | ---:|
| Baseline (sin poda) | 510.71 | 494.96 | 411.78 | 369.65 | 489.21 |
| Optimizada (poda `mes_atencion`) | 350.01 | 310.57 | 274.67 | 357.23 | 234.17 |

### Resumen estadístico

| Variante | Media (ms) | Mediana (ms) | Mín (ms) | Máx (ms) | Desv. Est. (ms) | CV (%) |
|---|---:|---:|---:|---:|---:|---:|
| Baseline (sin poda) | 455.26 | 489.21 | 369.65 | 510.71 | 61.29 | 13.46 |
| Optimizada (poda `mes_atencion`) | 305.33 | 310.57 | 234.17 | 357.23 | 51.77 | 16.96 |

- **Aceleración (mediana)**: **1.58×** (**36.52 %** de reducción de latencia).
- **Aceleración (media)**: **1.49×**.

### Muestra de filas conciliadas (idénticas en ambas variantes)

| Profesional | Servicio | Citas | Reprogramadas | Ausentismo (%) | Cancelación (%) | Anticipación (h) |
|---|---|---:|---:|---:|---:|---:|
| `Dr. C1-P01` | `Consulta Cardiologia` | 186 | 15 | 20.0 | 9.94 | 114.05 |
| `Dr. C1-P01` | `Consulta Dermatologia` | 179 | 9 | 12.98 | 13.53 | 118.82 |
| `Dr. C1-P01` | `Consulta Ginecologia` | 158 | 14 | 10.62 | 13.89 | 120.53 |
| `Dr. C1-P01` | `Consulta Medicina General` | 190 | 10 | 16.9 | 11.67 | 115.93 |
| `Dr. C1-P01` | `Consulta Ortopedia` | 166 | 10 | 12.3 | 16.67 | 116.53 |

---

## 5. Análisis de caché, calentamiento, dispersión y limitaciones

1. **Calentamiento (JIT y metadatos Parquet)**: la corrida de calentamiento suele ser significativamente más lenta que las corridas medidas porque la JVM compila el código generado por Catalyst (*WholeStageCodegen*) y carga metadatos de esquema/clases Parquet. Separar y reportar explícitamente el warmup evita atribuir artificialmente el costo de compilación JIT a la primera variante ejecutada.
2. **Caché de Spark vs. caché de páginas del SO**: antes de cada ejecución se invoca `spark.catalog.clearCache()` y no se utiliza `.cache()` sobre los DataFrames. Sin embargo, al leer archivos locales repetidamente, el *page cache* del kernel Linux mantiene bloques Parquet en RAM; por eso las corridas se ejecutan **alternadas (A, B, A, B, …)** para que ambas variantes operen bajo la misma temperatura del SO. En un almacenamiento en disco frío o en red/objeto (S3/GCS), la ganancia por leer 1 partición en lugar de 12 sería aún mayor porque se ahorra latencia real de I/O.
3. **Dispersión**: el coeficiente de variación (`CV = 13.46%` en baseline y `16.96%` en optimizada) refleja el ruido normal de recolección de basura de la JVM y contención de CPU en un contenedor local `local[2]`; por ello la mediana resulta más robusta que el promedio aritmético como indicador central.
4. **Limitaciones**:
   - Si el usuario solicita un rango que abarca el año completo (`12` meses), la poda de particiones no descarta meses y ambas variantes convergen al mismo costo de escaneo.
   - Si la consulta filtra únicamente por `fecha_creacion_sk` (en lugar de `fecha_atencion`), el particionamiento por `mes_atencion` no aporta poda directa porque una cita puede crearse semanas antes del mes de atención.
   - La medición se ejecuta en Spark local dentro del contenedor de Airflow con `local[2]`; en un clúster multinodo entraría además el costo de red en el shuffle, aunque las dimensiones pequeñas siguen beneficiándose de `BroadcastHashJoin`.

Esta optimización fue aplicada directamente a la consulta productiva de indicadores en `analytics/sql/indicadores.sql`.
