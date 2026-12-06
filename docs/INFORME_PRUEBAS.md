# Informe de pruebas — trazabilidad de requisitos e invariantes

Este informe recoge las **33 pruebas automatizadas** del proyecto y lo que verifica cada una: la trazabilidad de los requisitos funcionales (`RF1`–`RF21`) y de los invariantes (`I1`–`I8`). Los comandos para ejecutarlas están en [`docs/COMANDOS.md`](COMANDOS.md) y el informe completo, incluida la forma de ejecución, en [`docs/PRUEBAS.md`](PRUEBAS.md).

---

## 1. Trazabilidad a Requisitos Funcionales (`RF1`–`RF21`)

| RF | Descripción | Prueba automatizada |
|---|---|---|
| **RF1** | Alta de clínica y su administrador inicial | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF2** | Gestión de usuarios, cambio de rol y desactivación | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta`, `KeycloakDirectoryTests` |
| **RF3** | Crear y actualizar servicios de la clínica | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta`, `EntradasDTO_ValidanRestriccionesDeDominio` |
| **RF4** | Gestión de profesionales y servicios habilitados | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF5** | Definir y eliminar bloques de horario semanal | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF6** | Registrar bloqueos de agenda y listar citas en conflicto | `RF6_I3_BloqueoRetiraEspaciosYListaConflictos` |
| **RF7** | Consultar disponibilidad de un profesional (con caché Redis) | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes` |
| **RF8** | Buscar disponibilidad de un servicio en un rango de fechas | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF9** | Reservar una cita validando horario, bloqueos y solapes | `RF9_I1_CarreraTieneExactamenteUnaGanadora`, `RF9_I2_PacienteNoPuedeReservarDosProfesionalesAlMismoTiempo` |
| **RF10** | Reprogramar una cita de forma atómica | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes`, `RF10_ReprogramacionFallidaConservaLaReservaOriginal` |
| **RF11** | Cancelar una cita registrando motivo y usuario | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes` |
| **RF12** | Registrar desenlace (`atendida` / `ausente`) tras la hora de inicio | `RF12_RF13_RF15_RF18_RF19_NotasYAuditoriaRespetanPermisos` |
| **RF13** | Estados finales no admiten cambios | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes`, `RF12_RF13_RF15_RF18_RF19_NotasYAuditoriaRespetanPermisos` |
| **RF14** | Gestión de pacientes, búsqueda e historial de citas | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF15** | Crear y consultar nota clínica (solo el profesional de la cita) | `RF12_RF13_RF15_RF18_RF19_NotasYAuditoriaRespetanPermisos` |
| **RF16** | Consultar la agenda del día | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF17** | Validación de token y permisos por rol (`401` / `403`) | `RF17_SinToken401_RolInadecuado403`, `RF17_RolInadecuadoDevuelve403AunqueElCuerpoSeaInvalido`, `MedicalSecurityTests` |
| **RF18** | Auditoría de lecturas y escrituras de contacto y notas | `RF12_RF13_RF15_RF18_RF19_NotasYAuditoriaRespetanPermisos` |
| **RF19** | Consulta de bitácora de auditoría con filtros | `RF12_RF13_RF15_RF18_RF19_NotasYAuditoriaRespetanPermisos` |
| **RF20** | Conteo de citas por estado en un rango de fechas | `RF1_RF2_RF3_RF4_RF5_RF14_RF16_RF20_RF21_AdministracionCompleta` |
| **RF21** | Aislamiento multi-clínica | `I5_ParametrosYReferenciasNoPermitenFugaEntreClinicas`, `I5_I6_ModuloAdicional_RLSYBitacoraInmutable` |

---

## 2. Trazabilidad a Invariantes (`I1`–`I8`)

| Invariante | Qué garantiza | Prueba que lo verifica |
|---|---|---|
| **I1** | Sin solapes de citas vigentes para un mismo profesional | `RF9_I1_CarreraTieneExactamenteUnaGanadora` (dos peticiones simultáneas al mismo espacio: una devuelve `201` y la otra `409`). |
| **I2** | Sin solapes de citas vigentes para un mismo paciente | `RF9_I2_PacienteNoPuedeReservarDosProfesionalesAlMismoTiempo` (dos peticiones simultáneas con distintos profesionales: una `201` y una `409`). |
| **I3** | Sin reservas fuera del horario o dentro de un bloqueo | `RF6_I3_BloqueoRetiraEspaciosYListaConflictos` (rechaza reservas fuera de horario y dentro de rangos bloqueados con `400`). |
| **I4** | Duración de la cita calculada según el servicio | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes` (`horaFin - horaInicio == 30 min`). |
| **I5** | Aislamiento total entre clínicas (API y RLS en base de datos) | `I5_ParametrosYReferenciasNoPermitenFugaEntreClinicas` e `I5_I6_ModuloAdicional_RLSYBitacoraInmutable`. |
| **I6** | Bitácora de auditoría `append-only` | `I5_I6_ModuloAdicional_RLSYBitacoraInmutable` (`UPDATE`, `DELETE` y `TRUNCATE` fallan con `SQLSTATE 42501`). |
| **I7** | PostgreSQL es la única fuente de verdad al reservar | `RF9_I1_CarreraTieneExactamenteUnaGanadora`, `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes`. |
| **I8** | Invalidación inmediata de la caché al cambiar la disponibilidad | `RF7_RF9_RF10_RF11_I4_I7_I8_CacheYReprogramacionSonCoherentes` (verifica `cacheHit` y actualización inmediata tras reservar, reprogramar y cancelar). |

---

## Cobertura OLAP añadida

La Etapa 2 incorpora suites en `analytics/tests/` con trazabilidad E2-1 a E2-10 en
[`docs/PRUEBAS.md`](PRUEBAS.md#4-etapa-olap-e2-1-a-e2-10). Resumen de resultados
verificados en este entorno:

- 21 pruebas pytest de validación/observabilidad (imagen del extractor).
- 8 pruebas Spark locales de rechazos y generación + 5 de E2-4/E2-5 + 6 de DagBag +
  1 de propagación de fallos (imagen de Airflow).
- `airflow dags test medicitas_olap` con lote sintético: DagRun `success` y línea
  JSONL con cantidades, tiempos, indicadores y estado en `analytics/metrics/`.

El detalle de ejecución y evidencia está en [`docs/OLAP.md`](OLAP.md#6-pruebas).
## 3. Trazabilidad de Etapa 2 (`E2-1`–`E2-12` y módulo `R7`)

| Req. | Descripción | Pruebas automatizadas y evidencia reproducible | Resultado obtenido |
|---|---|---|---|
| **E2-1** | Contrato de extracción con esquema explícito sin PII y mínimo privilegio | `analytics/tests/test_extraction_e2_1_to_3.py::test_e2_1_e2_10_least_privilege_no_pii_and_no_physical_delete`, `test_e2_1_e2_2_lifecycle_changes_and_monotonic_version` (`003-olap-extraction.sql`, `analytics/pipelines/extract/schemas.py`) | 4/4 `PASSED` en `olap-extractor`; rol `app_olap_extractor` solo lee las 4 vistas sin PII y `DELETE ON cita` falla con `42501`. |
| **E2-2** | Selección incremental sin huecos, empates y concurrencia | `test_extraction_e2_1_to_3.py::test_e2_2_concurrent_writers_and_timestamp_ties_no_gaps` (`fn_olap_corte_citas` con `LOCK TABLE cita IN SHARE MODE` + `cambio_seq`) | `PASSED`: cero huecos y cero pérdidas ante escritores concurrentes y empates de timestamp. |
| **E2-3** | Lotes recuperables, escritura atómica y separación `extraction`/`warehouse` | `test_extraction_e2_1_to_3.py::test_e2_3_recoverable_batches_fault_injection_and_state_separation`, `analytics/tests/unit/test_validate.py` (21 casos) | 4/4 + 21/21 `PASSED`: interrupción de escritura deja lote incompleto rechazado; reintento recupera sin pérdida. |
| **E2-4** | Carga inicial e incremental con corte definido sin recargar particiones intactas | `analytics/tests/unit/test_olap_e2_4_e2_5.py::test_historico_e_incremental_sin_recargar_particion_intacta`, `test_generation.py` | 5/5 + 3/3 `OK`: solo reconstruye la partición afectada (`2026-01`), conservando intactas las demás. |
| **E2-5** | Transformaciones PySpark sin pandas, zonas horarias, versiones y cuarentena | `test_olap_e2_4_e2_5.py` (`test_fechas_y_zona_horaria_se_normalizan`, `test_version_antigua_no_revierte_estado_mas_reciente`, `test_rechazos_se_conservan_con_motivo_y_metricas`, `test_sin_pandas_en_el_pipeline`), `test_rejects_spark.py` (4 casos) | 5/5 + 4/4 `OK`: sin `pandas`, cuarentena en Parquet con `entidad`/`regla`/`motivo_rechazo` y métricas leídas/válidas/rechazadas/aplicadas. |
| **E2-6** | DAG de Airflow con 5 tareas, dependencias, reintentos, parámetros y métricas | `analytics/tests/unit/test_dag.py` (4 casos), `test_observability.py` (4 casos `pytest`) + ejecución `airflow dags test medicitas_olap` | 4/4 + 4/4 `OK`; corrida real `state=success` (carga inicial `61,687` citas en `26.5s` e incremental `61,688` citas en `34.0s`). |
| **E2-7** | Modelo estrella Parquet catalogado en Hive Metastore, particionado por `mes_atencion` | `test_olap_e2_4_e2_5.py`, `test_control_dataset_ca3_to_ca6.py` + consultas Beeline en sesión nueva sobre `medicitas_olap.*` | `OK`: tablas y vistas consultables por nombre tras reiniciar; `PartitionFilters` verificado en `EXPLAIN FORMATTED`. |
| **E2-8** | Actualizaciones idempotentes, reprogramación, zona de staging y recuperación de publicación | `test_control_dataset_ca3_to_ca6.py` (`fail_after=1`, bloqueo `publishing.json`, `--recover`, repetición idempotente `ya_aplicado`), `test_validate.py` | `OK`: publicación interrumpida bloquea consultas hasta recuperar; repetición de lote aplica 0 cambios y conserva todas las citas. |
| **E2-9** | Cuatro indicadores en Spark SQL y dashboard Superset con última carga y sin caché obsoleta | `test_control_dataset_ca3_to_ca6.py` (`EXPECTED_INDICATORS` incluyendo periodo vacío y denominadores nulos), `analytics/sql/indicadores.sql`, `test_superset_isolation_ca7.py` | `OK`: 4 indicadores conciliados al 100 %; los 5 gráficos en Superset responden `200 OK` con `Cache-Control: no-store`. |
| **E2-10** | Privacidad (sin PII) y aislamiento multi-clínica en Superset (roles mínimos, RLS, RBAC) | `test_extraction_e2_1_to_3.py` + `analytics/tests/test_superset_isolation_ca7.py` (6 pruebas contra Superset vivo) | 6/6 `OK`: `clinica1`/`clinica2` solo ven su `id_clinica`, manipulación de parámetros/SQL no filtra datos, SQL Lab y edición devuelven `403`, dashboards ajenos bloqueados (`403`/`404`). |
| **E2-11** | Ejecución local automatizada (`docker compose up -d --build`) y persistencia tras reinicio | `analytics/images/superset/entrypoint.sh` + `analytics/superset/bootstrap_superset.py` + prueba de reinicio `docker compose restart superset` + `CA7` | `OK`: los 10 servicios alcanzan `Healthy`; dashboard, roles y RLS se aprovisionan solos y sobreviven al reinicio. |
| **E2-12** | Optimización medida reproducible (≥3 corridas, equivalencia, plan `EXPLAIN`) | `analytics/benchmark/generate_dataset.py`, `run_benchmark.py`, `results_e2_12.json`, [`docs/RENDIMIENTO_OLAP.md`](RENDIMIENTO_OLAP.md), `analytics/tests/unit/test_benchmark_e2_12.py` (2 casos) | 2/2 `OK`: sobre `600,000` citas (semilla `20261205`, 5 corridas alternadas), mediana `489.21 ms → 310.57 ms` (**1.58×**, `-36.52 %`) con equivalencia exacta. |
| **R7** | Módulo SCD tipo 2 en `dim_profesional` (grupos de tres) | `analytics/tests/unit/test_scd2_profesional.py` (3 casos), `test_control_dataset_ca3_to_ca6.py` + recorrido real PostgreSQL → DAG → Beeline | 3/3 `OK` + Beeline real (`P:1:1:v1` Medicina General `1,258` citas, `P:1:1:v2` Cardiologia `1` cita, intervalos contiguos sin solape). |

---

## 4. Trazabilidad a Criterios de Aceptación (`CA1`–`CA8`)

| Criterio | Cobertura automatizada y operativa | Estado |
|---|---|---|
| **CA1. Instalación limpia** | `docker compose down -v && docker compose up -d --build --wait`, corrida inicial del DAG `medicitas_olap`, reinicio de `superset` y consulta en sesión nueva vía Beeline y API Superset. | Verificado |
| **CA2. Recorrido real** | `test_extraction_e2_1_to_3.py::test_e2_1_e2_2_lifecycle_changes_and_monotonic_version` (creación, cancelación, desenlace y reprogramación desde el OLTP) + actualización real de especialidad y cita verificada en Beeline. | Verificado (`4/4`) |
| **CA3. Repetición** | `test_control_dataset_ca3_to_ca6.py` (duplicado intra-lote + doble ejecución de `ctrl_inc_1` devolviendo `ya_aplicado` sin alterar hechos ni indicadores) y `test_generation.py::test_prepare_idempotente_con_el_mismo_lote`. | Verificado (`OK`) |
| **CA4. Recuperación** | `test_extraction_e2_1_to_3.py::test_e2_3_recoverable_batches_fault_injection_and_state_separation` (interrupción en escritura + concurrencia) y `test_control_dataset_ca3_to_ca6.py` (`fail_after=1`, permanencia de `publishing.json`, recuperación con `batch=None` sin perder citas ajenas). | Verificado (`OK`) |
| **CA5. Calidad y orden** | `test_control_dataset_ca3_to_ca6.py`, `test_olap_e2_4_e2_5.py` y `test_rejects_spark.py` (cuarentena Parquet con motivo y no reversión ante versión antigua `v1` tras `v2`). | Verificado (`OK`) |
| **CA6. Conciliación** | `test_control_dataset_ca3_to_ca6.py` concilia los 4 indicadores, periodo vacío (`2026-12`) y denominadores nulos contra los valores manuales de `EXPECTED_INDICATORS`; `test_superset_isolation_ca7.py` valida los 5 gráficos en Superset con `Cache-Control: no-store`. | Verificado (`OK`) |
| **CA7. Aislamiento** | `analytics/tests/test_superset_isolation_ca7.py` (cuentas restringidas `clinica1`/`clinica2`, manipulación de parámetros y `extras.where`, no-caché entre clínicas, bloqueo `403` en SQL Lab/edición, aislamiento de dashboard ajeno). | Verificado (`6/6`) |
| **CA8. Regresión y medición** | Suite completa Etapa 1 (`33/33` xUnit C#: concurrencia GiST, autenticación JWT y aislamiento RLS) + `test_benchmark_e2_12.py` (`2/2`) y `docs/RENDIMIENTO_OLAP.md`. | Verificado (`33/33` + `2/2`) |

---

## 5. Conjunto pequeño de control y resultados esperados manuales (`CA3`–`CA6`, `R7`)

Definido de forma reproducible en `analytics/tests/unit/control_dataset.py` y verificado en `analytics/tests/unit/test_control_dataset_ca3_to_ca6.py`:

- **Composición**: 3 clínicas (`Central`, `Norte`, `Sur`), 3 especialidades (`General`, `Cardiologia`, `Pediatria`), 4 profesionales (con cambio SCD tipo 2 de `Dra. Ana`: `General → Cardiologia` el `2026-10-15 12:00 UTC`), 3 meses activos (`2026-09`, `2026-10`, `2026-11`) y 1 mes vacío (`2026-12`).
- **Eventos incluidos**: Lote 1 inicial (`8` citas) + Lote 2 incremental (`1` cancelación `v2` con duplicado exacto y versión atrasada `v1` que no revierte, `1` reprogramación `104 → 106` con anticipación propia de `96h`, `2` citas nuevas en `2026-10` y `2026-11` para forzar fallo tras 1 partición `fail_after=1`, y `2` registros inválidos enviados a cuarentena). Total final válido: **`11` citas**.

| Escenario | Clínica | Periodo `[desde, hasta)` | Citas por estado | Ausentismo (%) | Cancelación (%) | Anticipación media (h) |
|---|---:|---|---|---:|---:|---:|
| Completo + reprogramación + SCD2 | 1 | `2026-10-01` a `2026-11-01` | `atendida: 3`, `ausente: 1`, `cancelada: 1`, `reprogramada: 1` (`total: 6`) | `25.0` (`1 / 4`) | `20.0` (`1 / 5`) | `48.0` (`(24+48+48+24+96)/5`) |
| Denominador nulo en ausentismo | 2 | `2026-09-01` a `2026-10-01` | `reservada: 1`, `cancelada: 1` (`total: 2`) | `NULL` (`0 / 0`) | `50.0` (`1 / 2`) | `36.0` (`(24+48)/2`) |
| Solo reprogramadas (3 denominadores nulos) | 3 | `2026-11-01` a `2026-12-01` | `reprogramada: 1` (`total: 1`) | `NULL` | `NULL` | `NULL` |
| Periodo vacío | 1 | `2026-12-01` a `2027-01-01` | Ninguna (`total: 0`) | `NULL` | `NULL` | `NULL` |

---

## 6. Comandos reproducibles para ejecutar todas las pruebas

```bash
# 1) Regresión Etapa 1 (33 pruebas C# xUnit: concurrencia, auth, RLS)
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests

# 2) Extracción OLAP + validación de manifiestos/ventanas + observabilidad (4 + 21 + 4 = 29 pytest)
docker compose --profile olap run --rm --entrypoint pytest olap-extractor -v \
  /app/tests/test_extraction_e2_1_to_3.py \
  /app/tests/unit/test_validate.py \
  /app/tests/unit/test_observability.py

# 3) Suite PySpark/DAG/SCD2/Control/Benchmark en Airflow (22 pruebas unittest)
docker compose exec -T -w /opt/medicitas/tests/unit airflow \
  python -W ignore::ResourceWarning -m unittest -v \
  test_dag test_generation test_olap_e2_4_e2_5 \
  test_rejects_spark test_scd2_profesional test_benchmark_e2_12 \
  test_control_dataset_ca3_to_ca6

# 4) Aislamiento, RLS, RBAC y no-caché en Apache Superset (6 pruebas CA7)
docker compose exec -T \
  -e SUPERSET_BASE_URL=http://superset:8088 \
  -e SUPERSET_ADMIN_PASSWORD=admin \
  -e SUPERSET_CLINIC_PASSWORD=MediCitasOlap123! \
  airflow python /opt/medicitas/tests/test_superset_isolation_ca7.py -v
```
