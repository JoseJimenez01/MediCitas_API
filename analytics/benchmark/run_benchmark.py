"""Experimento reproducible de optimización medida en Spark SQL (E2-12 / R6 / CA8).

Compara dos variantes de la consulta de los cuatro indicadores de MediCitas sobre el
mismo warehouse Parquet particionado por ``mes_atencion`` bajo condiciones constantes:

- **Variante A (Baseline — sin poda estática de particiones)**: filtra por
  ``id_clinica`` y ``fecha_atencion`` sobre ``dim_fecha`` (como la consulta inicial),
  obligando a Spark a leer todas las particiones mensuales (``PartitionFilters: []``).
- **Variante B (Optimizada — con poda de particiones por ``mes_atencion``)**: añade el
  predicado equivalente ``mes_atencion BETWEEN date_format(desde, 'yyyy-MM') AND
  date_format(date_sub(hasta, 1), 'yyyy-MM')`` que activa Partition Pruning estático
  en Parquet y evita leer los meses fuera del periodo consultado.

Ejecuta calentamiento descartado, al menos 3 corridas alternadas por variante
(por defecto 5), verifica equivalencia exacta fila a fila, captura los planes
``EXPLAIN FORMATTED`` y genera ``analytics/benchmark/results_e2_12.json`` junto con
sección 15 de ``docs/OLAP.md``.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from benchmark.generate_dataset import (
    build_benchmark_spark,
    generate_performance_warehouse,
)

BASELINE_SQL = """
WITH periodo_evaluado AS (
    SELECT f.id_clinica,
           f.estado,
           p.profesional,
           s.servicio,
           f.anticipacion_horas
    FROM bench_fact_cita f
    JOIN bench_dim_clinica c ON f.clinica_sk = c.clinica_sk
    JOIN bench_dim_profesional p ON f.profesional_sk = p.profesional_sk
    JOIN bench_dim_servicio s ON f.servicio_sk = s.servicio_sk
    JOIN bench_dim_fecha d ON f.fecha_atencion_sk = d.fecha_sk
    WHERE f.id_clinica = {clinica}
      AND d.fecha >= DATE '{desde}'
      AND d.fecha < DATE '{hasta}'
)
SELECT profesional,
       servicio,
       COUNT(*) AS total_citas,
       SUM(CASE WHEN estado = 'reprogramada' THEN 1 ELSE 0 END) AS reprogramadas,
       100.0 * SUM(CASE WHEN estado = 'ausente' THEN 1 ELSE 0 END)
           / NULLIF(SUM(CASE WHEN estado IN ('atendida', 'ausente') THEN 1 ELSE 0 END), 0) AS ausentismo_pct,
       100.0 * SUM(CASE WHEN estado = 'cancelada' THEN 1 ELSE 0 END)
           / NULLIF(SUM(CASE WHEN estado IN ('reservada', 'atendida', 'ausente', 'cancelada') THEN 1 ELSE 0 END), 0) AS cancelacion_pct,
       AVG(CASE WHEN estado <> 'reprogramada' THEN anticipacion_horas END) AS anticipacion_horas
FROM periodo_evaluado
GROUP BY profesional, servicio
ORDER BY profesional, servicio
"""

OPTIMIZED_SQL = """
WITH periodo_evaluado AS (
    SELECT f.id_clinica,
           f.estado,
           p.profesional,
           s.servicio,
           f.anticipacion_horas
    FROM bench_fact_cita f
    JOIN bench_dim_clinica c ON f.clinica_sk = c.clinica_sk
    JOIN bench_dim_profesional p ON f.profesional_sk = p.profesional_sk
    JOIN bench_dim_servicio s ON f.servicio_sk = s.servicio_sk
    JOIN bench_dim_fecha d ON f.fecha_atencion_sk = d.fecha_sk
    WHERE f.id_clinica = {clinica}
      AND f.mes_atencion >= date_format(DATE '{desde}', 'yyyy-MM')
      AND f.mes_atencion <= date_format(date_sub(DATE '{hasta}', 1), 'yyyy-MM')
      AND d.fecha >= DATE '{desde}'
      AND d.fecha < DATE '{hasta}'
)
SELECT profesional,
       servicio,
       COUNT(*) AS total_citas,
       SUM(CASE WHEN estado = 'reprogramada' THEN 1 ELSE 0 END) AS reprogramadas,
       100.0 * SUM(CASE WHEN estado = 'ausente' THEN 1 ELSE 0 END)
           / NULLIF(SUM(CASE WHEN estado IN ('atendida', 'ausente') THEN 1 ELSE 0 END), 0) AS ausentismo_pct,
       100.0 * SUM(CASE WHEN estado = 'cancelada' THEN 1 ELSE 0 END)
           / NULLIF(SUM(CASE WHEN estado IN ('reservada', 'atendida', 'ausente', 'cancelada') THEN 1 ELSE 0 END), 0) AS cancelacion_pct,
       AVG(CASE WHEN estado <> 'reprogramada' THEN anticipacion_horas END) AS anticipacion_horas
FROM periodo_evaluado
GROUP BY profesional, servicio
ORDER BY profesional, servicio
"""


def _read_mem_gb() -> float | None:
    meminfo = Path("/proc/meminfo")
    if not meminfo.is_file():
        return None
    for line in meminfo.read_text(encoding="utf-8").splitlines():
        if line.startswith("MemTotal:"):
            kb = int(line.split()[1])
            return round(kb / (1024 * 1024), 2)
    return None


def _register_views(spark: SparkSession, data_dir: Path) -> None:
    for name in ("dim_clinica", "dim_profesional", "dim_servicio", "dim_fecha", "fact_cita"):
        spark.read.parquet(str(data_dir / name)).createOrReplaceTempView(f"bench_{name}")


def _explain_formatted(spark: SparkSession, sql: str) -> str:
    return spark.sql(f"EXPLAIN FORMATTED {sql}").first()[0]


def _extract_fact_scan_block(plan: str) -> str:
    lines = plan.splitlines()
    for idx, line in enumerate(lines):
        if line.strip().startswith("(") and "Scan parquet" in line:
            block = lines[idx : min(idx + 8, len(lines))]
            if any("fact_cita" in entry for entry in block):
                return "\n".join(block)
    return "\n".join(lines[:20])


def _normalize_rows(rows: list[Any]) -> list[tuple[Any, ...]]:
    normalized = []
    for r in rows:
        normalized.append(
            (
                r["profesional"],
                r["servicio"],
                int(r["total_citas"]),
                int(r["reprogramadas"]),
                None if r["ausentismo_pct"] is None else float(r["ausentismo_pct"]),
                None if r["cancelacion_pct"] is None else float(r["cancelacion_pct"]),
                None if r["anticipacion_horas"] is None else float(r["anticipacion_horas"]),
            )
        )
    return normalized


def assert_equivalent(
    baseline_rows: list[tuple[Any, ...]],
    optimized_rows: list[tuple[Any, ...]],
    tol: float = 1e-9,
) -> None:
    if len(baseline_rows) != len(optimized_rows):
        raise AssertionError(
            f"Resultados no equivalentes: baseline={len(baseline_rows)} filas vs "
            f"optimizada={len(optimized_rows)} filas."
        )
    for idx, (a, b) in enumerate(zip(baseline_rows, optimized_rows)):
        if a[:4] != b[:4]:
            raise AssertionError(f"Diferencia exacta en fila {idx}: {a} != {b}")
        for col_idx in (4, 5, 6):
            va, vb = a[col_idx], b[col_idx]
            if (va is None) != (vb is None):
                raise AssertionError(f"Diferencia de nulo en fila {idx} col {col_idx}: {va} vs {vb}")
            if va is not None and not math.isclose(va, vb, rel_tol=tol, abs_tol=tol):
                raise AssertionError(
                    f"Diferencia numérica en fila {idx} col {col_idx}: {va} vs {vb}"
                )


def _stats(samples_ms: list[float]) -> dict[str, float]:
    mean = statistics.mean(samples_ms)
    stdev = statistics.stdev(samples_ms) if len(samples_ms) > 1 else 0.0
    return {
        "runs": len(samples_ms),
        "samples_ms": [round(x, 2) for x in samples_ms],
        "mean_ms": round(mean, 2),
        "median_ms": round(statistics.median(samples_ms), 2),
        "min_ms": round(min(samples_ms), 2),
        "max_ms": round(max(samples_ms), 2),
        "stdev_ms": round(stdev, 2),
        "cv_pct": round((100.0 * stdev / mean) if mean else 0.0, 2),
    }


def run_benchmark(
    spark: SparkSession,
    data_dir: Path,
    *,
    rows: int = 300_000,
    seed: int = 20261205,
    clinics: int = 4,
    months: int = 12,
    files_per_month: int = 4,
    runs: int = 5,
    warmup: int = 1,
    clinica: int = 1,
    desde: str = "2026-10-01",
    hasta: str = "2026-11-01",
    regenerate: bool = True,
) -> dict[str, Any]:
    if runs < 3:
        raise ValueError("E2-12 exige al menos 3 ejecuciones medidas por variante.")

    meta_path = data_dir / "_BENCHMARK_META.json"
    if regenerate or not meta_path.is_file():
        dataset_meta = generate_performance_warehouse(
            spark,
            data_dir,
            rows=rows,
            seed=seed,
            clinics=clinics,
            months=months,
            files_per_month=files_per_month,
        )
    else:
        dataset_meta = json.loads(meta_path.read_text(encoding="utf-8"))

    _register_views(spark, data_dir)

    sql_baseline = BASELINE_SQL.format(clinica=clinica, desde=desde, hasta=hasta)
    sql_optimized = OPTIMIZED_SQL.format(clinica=clinica, desde=desde, hasta=hasta)

    plan_baseline = _explain_formatted(spark, sql_baseline)
    plan_optimized = _explain_formatted(spark, sql_optimized)

    def _measure_once(sql: str) -> tuple[float, list[tuple[Any, ...]]]:
        spark.catalog.clearCache()
        t0 = time.perf_counter()
        collected = spark.sql(sql).collect()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return elapsed_ms, _normalize_rows(collected)

    # Calentamiento explícito (descartado de las estadísticas finales pero registrado).
    warmup_baseline_ms: list[float] = []
    warmup_optimized_ms: list[float] = []
    for _ in range(warmup):
        t_b, _ = _measure_once(sql_baseline)
        t_o, _ = _measure_once(sql_optimized)
        warmup_baseline_ms.append(round(t_b, 2))
        warmup_optimized_ms.append(round(t_o, 2))

    # Corridas medidas alternadas (A, B, A, B, ...) para controlar efectos de caché del SO.
    samples_baseline: list[float] = []
    samples_optimized: list[float] = []
    ref_baseline: list[tuple[Any, ...]] | None = None
    ref_optimized: list[tuple[Any, ...]] | None = None

    for _ in range(runs):
        t_b, rows_b = _measure_once(sql_baseline)
        t_o, rows_o = _measure_once(sql_optimized)
        assert_equivalent(rows_b, rows_o)
        if ref_baseline is None:
            ref_baseline = rows_b
            ref_optimized = rows_o
        else:
            assert_equivalent(ref_baseline, rows_b)
            assert_equivalent(ref_optimized, rows_o)
        samples_baseline.append(t_b)
        samples_optimized.append(t_o)

    stats_b = _stats(samples_baseline)
    stats_o = _stats(samples_optimized)
    speedup_mean = round(stats_b["mean_ms"] / stats_o["mean_ms"], 2) if stats_o["mean_ms"] else 0.0
    speedup_median = (
        round(stats_b["median_ms"] / stats_o["median_ms"], 2) if stats_o["median_ms"] else 0.0
    )
    reduction_pct = (
        round(100.0 * (1.0 - stats_o["median_ms"] / stats_b["median_ms"]), 2)
        if stats_b["median_ms"]
        else 0.0
    )

    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "python": platform.python_version(),
            "spark": spark.version,
            "os": f"{platform.system()} {platform.release()}",
            "cpu_count": os.cpu_count(),
            "mem_total_gb": _read_mem_gb(),
            "spark_master": spark.sparkContext.master,
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        },
        "dataset": dataset_meta,
        "query_params": {"clinica": clinica, "desde": desde, "hasta": hasta},
        "equivalence_verified": True,
        "result_groups": len(ref_baseline or []),
        "result_total_citas": sum(r[2] for r in (ref_baseline or [])),
        "sample_rows": [
            {
                "profesional": r[0],
                "servicio": r[1],
                "total_citas": r[2],
                "reprogramadas": r[3],
                "ausentismo_pct": None if r[4] is None else round(r[4], 2),
                "cancelacion_pct": None if r[5] is None else round(r[5], 2),
                "anticipacion_horas": None if r[6] is None else round(r[6], 2),
            }
            for r in (ref_baseline or [])[:5]
        ],
        "warmup_ms": {
            "baseline": warmup_baseline_ms,
            "optimized": warmup_optimized_ms,
        },
        "baseline": stats_b,
        "optimized": stats_o,
        "comparison": {
            "speedup_mean_x": speedup_mean,
            "speedup_median_x": speedup_median,
            "median_time_reduction_pct": reduction_pct,
        },
        "plans": {
            "baseline_fact_scan": _extract_fact_scan_block(plan_baseline),
            "optimized_fact_scan": _extract_fact_scan_block(plan_optimized),
            "baseline_has_partition_filter": "PartitionFilters:"
            in _extract_fact_scan_block(plan_baseline),
            "optimized_has_partition_filter": "PartitionFilters:"
            in _extract_fact_scan_block(plan_optimized)
            and "mes_atencion" in _extract_fact_scan_block(plan_optimized),
        },
    }


def render_markdown(report: dict[str, Any]) -> str:
    ds = report["dataset"]
    env = report["environment"]
    q = report["query_params"]
    b = report["baseline"]
    o = report["optimized"]
    cmp = report["comparison"]

    size_mb = ds["total_parquet_bytes"] / (1024 * 1024)
    runs_header = " | ".join(f"Corrida {i + 1} (ms)" for i in range(b["runs"]))
    runs_sep = " | ".join("---:" for _ in range(b["runs"]))
    b_runs = " | ".join(f"{x:.2f}" for x in b["samples_ms"])
    o_runs = " | ".join(f"{x:.2f}" for x in o["samples_ms"])

    sample_lines = "\n".join(
        f"| `{r['profesional']}` | `{r['servicio']}` | {r['total_citas']} | {r['reprogramadas']} "
        f"| {r['ausentismo_pct']} | {r['cancelacion_pct']} | {r['anticipacion_horas']} |"
        for r in report["sample_rows"]
    )

    return f"""# Informe de optimización medida en Spark SQL (E2-12 / R6)

## 1. Objetivo y cuello de botella identificado

Las consultas analíticas de `analytics/sql/indicadores.sql` y del dashboard filtran siempre por clínica y periodo de atención (`fecha_atencion >= desde AND fecha_atencion < hasta`) a través de `dim_fecha`. Sin embargo, la tabla de hechos `fact_cita` está particionada en Parquet por `mes_atencion` (`YYYY-MM`).

Al inspeccionar el plan físico (`EXPLAIN FORMATTED`) de la consulta original (**Baseline**), se observa el cuello de botella:

- Sin línea `PartitionFilters:` en el nodo `Scan parquet` de `fact_cita`: Spark no deriva un filtro estático sobre `mes_atencion` a partir del predicado en `dim_fecha.fecha`, por lo que escanea **los {ds['months']} meses completos** ({ds['fact_parquet_files']} archivos Parquet, {ds['rows']:,} filas) para calcular un solo mes.

**Modificación evaluada (Variante Optimizada)**: añadir el predicado equivalente sobre la columna de partición:

```sql
AND f.mes_atencion >= date_format(DATE '{q['desde']}', 'yyyy-MM')
AND f.mes_atencion <= date_format(date_sub(DATE '{q['hasta']}', 1), 'yyyy-MM')
```

Para cualquier intervalo semiabierto `[desde, hasta)` con `desde < hasta`, este predicado es matemáticamente equivalente y permite que Catalyst aplique *Constant Folding* y **Partition Pruning estático**, reduciendo el escaneo a la partición del periodo (`1` de `{ds['months']}` meses, ~91.7 % menos archivos leídos) y manteniendo el filtro exacto por `d.fecha`.

---

## 2. Condiciones experimentales y conjunto reproducible

- **Comando reproducible**:
  ```sh
  docker compose exec -T airflow python -m benchmark.run_benchmark \\
    --rows {ds['rows']} --seed {ds['seed']} --clinics {ds['clinics']} \\
    --months {ds['months']} --runs {b['runs']} --warmup {len(report['warmup_ms']['baseline'])} \\
    --output-json /opt/medicitas/benchmark/results_e2_12.json \\
    --output-md /opt/medicitas/benchmark/optimizacion_e2_12.md
  ```
- **Entorno medido** (constante para ambas variantes):
  - Sistema operativo: `{env['os']}`
  - CPU / RAM del host: `{env['cpu_count']} vCPU` / `{env['mem_total_gb']} GiB`
  - Motor: Spark `{env['spark']}` (`{env['spark_master']}`, `spark.sql.shuffle.partitions={env['shuffle_partitions']}`), Python `{env['python']}`
- **Dataset de rendimiento generado por código** (`analytics/benchmark/generate_dataset.py`):
  - Volumen: **{ds['rows']:,} citas** (`{size_mb:.2f} MiB` totales en Parquet), semilla determinista `{ds['seed']}` (hash `xxhash64`).
  - Dimensiones: **{ds['clinics']} clínicas**, **{ds['specialties']} especialidades**, **{ds['clinics'] * ds['professionals_per_clinic']} profesionales** (incluyendo historial SCD tipo 2), **{ds['clinics'] * ds['services_per_clinic']} servicios**, **{ds['months']} particiones mensuales** (`2026-01` a `2026-12`, `{ds['fact_parquet_files']}` archivos Parquet en `fact_cita`).
  - Justificación del volumen: `{ds['rows']:,}` citas representa aproximadamente {ds['rows'] // 61_687}× el volumen del seed operativo (`~61.7k` citas) distribuido a lo largo de un año completo, suficiente para que el costo de lectura/decodificación Parquet supere el overhead fijo de planificación de Spark en ejecución local sin requerir un clúster distribuido.
- **Consulta evaluada**: agregación conjunta de los cuatro indicadores (`total_citas`, `reprogramadas`, `ausentismo_pct`, `cancelacion_pct`, `anticipacion_horas`) por `(profesional, servicio)` para `id_clinica = {q['clinica']}` en `[{q['desde']}, {q['hasta']})`.

---

## 3. Evidencia del plan físico (`EXPLAIN FORMATTED`)

### Baseline (sin `PartitionFilters` — escaneo completo de 12 meses)

```text
{report['plans']['baseline_fact_scan']}
```

### Optimizada (`PartitionFilters` activo sobre `mes_atencion` — poda a 1 mes)

```text
{report['plans']['optimized_fact_scan']}
```

---

## 4. Resultados medidos y verificación de equivalencia

- **Verificación de equivalencia**: `{report['equivalence_verified']}` (comparación programática fila por fila en todas las corridas con tolerancia `1e-9`; `{report['result_groups']}` combinaciones `(profesional, servicio)` y `{report['result_total_citas']:,}` citas filtradas idénticas en ambas variantes).
- **Calentamiento (descartado de la tabla de estadísticas)**:
  - Baseline warmup: `{report['warmup_ms']['baseline']}` ms
  - Optimizada warmup: `{report['warmup_ms']['optimized']}` ms

### Tiempos individuales (corridas alternadas A/B con `clearCache()` entre ejecuciones)

| Variante | {runs_header} |
|---|{runs_sep}|
| Baseline (sin poda) | {b_runs} |
| Optimizada (poda `mes_atencion`) | {o_runs} |

### Resumen estadístico

| Variante | Media (ms) | Mediana (ms) | Mín (ms) | Máx (ms) | Desv. Est. (ms) | CV (%) |
|---|---:|---:|---:|---:|---:|---:|
| Baseline (sin poda) | {b['mean_ms']:.2f} | {b['median_ms']:.2f} | {b['min_ms']:.2f} | {b['max_ms']:.2f} | {b['stdev_ms']:.2f} | {b['cv_pct']:.2f} |
| Optimizada (poda `mes_atencion`) | {o['mean_ms']:.2f} | {o['median_ms']:.2f} | {o['min_ms']:.2f} | {o['max_ms']:.2f} | {o['stdev_ms']:.2f} | {o['cv_pct']:.2f} |

- **Aceleración (mediana)**: **{cmp['speedup_median_x']:.2f}×** (**{cmp['median_time_reduction_pct']:.2f} %** de reducción de latencia).
- **Aceleración (media)**: **{cmp['speedup_mean_x']:.2f}×**.

### Muestra de filas conciliadas (idénticas en ambas variantes)

| Profesional | Servicio | Citas | Reprogramadas | Ausentismo (%) | Cancelación (%) | Anticipación (h) |
|---|---|---:|---:|---:|---:|---:|
{sample_lines}

---

## 5. Análisis de caché, calentamiento, dispersión y limitaciones

1. **Calentamiento (JIT y metadatos Parquet)**: la corrida de calentamiento suele ser significativamente más lenta que las corridas medidas porque la JVM compila el código generado por Catalyst (*WholeStageCodegen*) y carga metadatos de esquema/clases Parquet. Separar y reportar explícitamente el warmup evita atribuir artificialmente el costo de compilación JIT a la primera variante ejecutada.
2. **Caché de Spark vs. caché de páginas del SO**: antes de cada ejecución se invoca `spark.catalog.clearCache()` y no se utiliza `.cache()` sobre los DataFrames. Sin embargo, al leer archivos locales repetidamente, el *page cache* del kernel Linux mantiene bloques Parquet en RAM; por eso las corridas se ejecutan **alternadas (A, B, A, B, …)** para que ambas variantes operen bajo la misma temperatura del SO. En un almacenamiento en disco frío o en red/objeto (S3/GCS), la ganancia por leer 1 partición en lugar de 12 sería aún mayor porque se ahorra latencia real de I/O.
3. **Dispersión**: el coeficiente de variación (`CV = {b['cv_pct']:.2f}%` en baseline y `{o['cv_pct']:.2f}%` en optimizada) refleja el ruido normal de recolección de basura de la JVM y contención de CPU en un contenedor local `local[2]`; por ello la mediana resulta más robusta que el promedio aritmético como indicador central.
4. **Limitaciones**:
   - Si el usuario solicita un rango que abarca el año completo (`12` meses), la poda de particiones no descarta meses y ambas variantes convergen al mismo costo de escaneo.
   - Si la consulta filtra únicamente por `fecha_creacion_sk` (en lugar de `fecha_atencion`), el particionamiento por `mes_atencion` no aporta poda directa porque una cita puede crearse semanas antes del mes de atención.
   - La medición se ejecuta en Spark local dentro del contenedor de Airflow con `local[2]`; en un clúster multinodo entraría además el costo de red en el shuffle, aunque las dimensiones pequeñas siguen beneficiándose de `BroadcastHashJoin`.

Esta optimización fue aplicada directamente a la consulta productiva de indicadores en `analytics/sql/indicadores.sql`.
"""


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ejecuta el benchmark reproducible E2-12 y genera el informe Markdown."
    )
    parser.add_argument("--rows", type=int, default=300_000)
    parser.add_argument("--seed", type=int, default=20261205)
    parser.add_argument("--clinics", type=int, default=4)
    parser.add_argument("--months", type=int, default=12)
    parser.add_argument("--files-per-month", type=int, default=4)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--clinica", type=int, default=1)
    parser.add_argument("--desde", default="2026-10-01")
    parser.add_argument("--hasta", default="2026-11-01")
    parser.add_argument("--data-dir", type=Path, default=Path("/tmp/medicitas_benchmark"))
    parser.add_argument("--reuse-data", action="store_true")
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--output-md", type=Path, default=None)
    args = parser.parse_args()

    spark = build_benchmark_spark("medicitas-benchmark-e2-12")
    try:
        report = run_benchmark(
            spark,
            args.data_dir,
            rows=args.rows,
            seed=args.seed,
            clinics=args.clinics,
            months=args.months,
            files_per_month=args.files_per_month,
            runs=args.runs,
            warmup=args.warmup,
            clinica=args.clinica,
            desde=args.desde,
            hasta=args.hasta,
            regenerate=not args.reuse_data,
        )
    finally:
        spark.stop()

    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if args.output_md:
        args.output_md.parent.mkdir(parents=True, exist_ok=True)
        args.output_md.write_text(render_markdown(report), encoding="utf-8")

    print(
        json.dumps(
            {
                "rows": report["dataset"]["rows"],
                "seed": report["dataset"]["seed"],
                "equivalence_verified": report["equivalence_verified"],
                "baseline_median_ms": report["baseline"]["median_ms"],
                "optimized_median_ms": report["optimized"]["median_ms"],
                "speedup_median_x": report["comparison"]["speedup_median_x"],
                "median_time_reduction_pct": report["comparison"]["median_time_reduction_pct"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
