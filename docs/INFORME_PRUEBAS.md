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

## 2.1. Cobertura OLAP añadida (**192 pruebas automatizadas totales**: 33 Etapa 1 + 159 Etapa 2)

La Etapa 2 incorpora suites en `analytics/tests/` con trazabilidad completa `E2-1` a `E2-12`, `CA1` a `CA8` y `R7` (detalle adicional en [`docs/PRUEBAS.md`](PRUEBAS.md#4-etapa-olap-e2-1-a-e2-10) y [`docs/OLAP.md`](OLAP.md#6-pruebas)). Resumen de resultados verificados en este entorno:

- **33 pruebas C# xUnit** de regresión Etapa 1 (`MedicalIntegrationTests` + unitarias).
- **99 pruebas `pytest`** en `olap-extractor`: extracción OLTP (`4`), validación de manifiestos y ventanas (`21`), observabilidad JSONL (`5`), contratos Arrow/PII, máquina de estado `watermarks.json` y locks (`38`), y seguridad/configuración estática de Superset (`31`).
- **48 pruebas `unittest`** en `airflow` (PySpark + Airflow DagBag): estructura y fallos del DAG (`6 + 1`), generación/idempotencia (`3`), E2-4/E2-5 (`5`), cuarentena Spark (`4`), SCD Tipo 2 en `dim_profesional` (`8`), benchmark reproducible E2-12 (`2`), conjunto pequeño de control `CA3`–`CA6` (`1`) y reglas granulares de transformación, zonas horarias y particiones (`18`).
- **12 pruebas de integración `CA7`** contra Apache Superset activo (`test_superset_isolation_ca7.py`).
- `airflow dags test medicitas_olap` end-to-end con DagRun `success` y línea JSONL de métricas en `analytics/metrics/`.

## 3. Trazabilidad de Etapa 2 (`E2-1`–`E2-12` y módulo `R7`)

| Req. | Descripción | Pruebas automatizadas y evidencia reproducible | Resultado obtenido |
|---|---|---|---|
| **E2-1** | Contrato de extracción con esquema explícito sin PII y mínimo privilegio | `analytics/tests/test_extraction_e2_1_to_3.py` (4), `analytics/tests/unit/test_extract_contracts_and_state.py` (16 casos de esquemas Arrow y rechazo PII) | `4/4` + `16/16` `PASSED`: rol `app_olap_extractor` solo lee las 4 vistas sin PII y `DELETE ON cita` falla con `42501`. |
| **E2-2** | Selección incremental sin huecos, empates y concurrencia | `test_extraction_e2_1_to_3.py::test_e2_2_concurrent_writers_and_timestamp_ties_no_gaps` (`fn_olap_corte_citas` con `LOCK TABLE cita IN SHARE MODE` + `cambio_seq`) | `PASSED`: cero huecos y cero pérdidas ante escritores concurrentes y empates de timestamp. |
| **E2-3** | Lotes recuperables, escritura atómica y separación `extraction`/`warehouse` | `test_extraction_e2_1_to_3.py` (4), `test_validate.py` (21), `test_extract_contracts_and_state.py` (22 casos de estado, corrupción, manifiesto incompleto y locks) | `PASSED`: interrupción de escritura deja lote rechazado; reintento recupera sin pérdida y separa `extraction`/`warehouse`. |
| **E2-4** | Carga inicial e incremental con corte definido sin recargar particiones intactas | `test_olap_e2_4_e2_5.py` (5), `test_generation.py` (3), `test_transform_rules_spark.py` (traslado de mes `2026-01 → 2026-02` sin tocar `2026-03`) | `OK`: reconstruye únicamente las particiones afectadas, conservando intactas las demás. |
| **E2-5** | Transformaciones PySpark sin pandas, zonas horarias, versiones y cuarentena | `test_olap_e2_4_e2_5.py` (5), `test_rejects_spark.py` (4), `test_transform_rules_spark.py` (18 casos: zonas horarias CR/PA, cruce fin de mes, cada regla `cita_invalida`, todas las FKs y versiones desordenadas) | `OK`: sin `pandas`, cuarentena en Parquet con `entidad`/`regla`/`motivo_rechazo` y métricas consistentes. |
| **E2-6** | DAG de Airflow con 5 tareas, dependencias, reintentos, parámetros y métricas | `test_dag.py` (6), `test_dag_failure.py` (1), `test_observability.py` (5 `pytest`) + ejecución `airflow dags test medicitas_olap` | `OK`: `state=success` en carga inicial (`61,687` citas) e incremental (`61,688` citas), y propagación de fallos verificada. |
| **E2-7** | Modelo estrella Parquet catalogado en Hive Metastore, particionado por `mes_atencion` | `test_olap_e2_4_e2_5.py`, `test_control_dataset_ca3_to_ca6.py`, `test_transform_rules_spark.py` + consultas Beeline en sesión nueva sobre `medicitas_olap.*` | `OK`: tablas y vistas consultables por nombre tras reiniciar; `PartitionFilters` verificado en `EXPLAIN FORMATTED`. |
| **E2-8** | Actualizaciones idempotentes, reprogramación, zona de staging y recuperación de publicación | `test_control_dataset_ca3_to_ca6.py` (`fail_after=1`, bloqueo `publishing.json`, `--recover`, repetición `ya_aplicado`), `test_extract_contracts_and_state.py` (locks `LOCK_EX`/`LOCK_SH`), `test_transform_rules_spark.py` (reprogramación inter-lote) | `OK`: publicación interrumpida bloquea consultas hasta recuperar; repetición aplica 0 cambios y conserva todas las citas. |
| **E2-9** | Cuatro indicadores en Spark SQL y dashboard Superset con última carga y sin caché obsoleta | `test_control_dataset_ca3_to_ca6.py` (`EXPECTED_INDICATORS` incluyendo periodo vacío y denominadores nulos), `analytics/sql/indicadores.sql`, `test_superset_isolation_ca7.py` (12) | `OK`: 4 indicadores conciliados al 100 %; los 5 gráficos en Superset responden `200 OK` con `Cache-Control: no-store`. |
| **E2-10** | Privacidad (sin PII) y aislamiento multi-clínica en Superset (roles mínimos, RLS, RBAC) | `test_extraction_e2_1_to_3.py` (4), `test_superset_security_unit.py` (31 auditorías de roles/config/zip) + `test_superset_isolation_ca7.py` (12 contra Superset vivo) | `OK`: `clinica1`/`clinica2`/`clinica3` conciliadas con `admin`, filtros nativos aislados, manipulación bloqueada, `403` en SQL Lab y edición/`DELETE`, dashboards ajenos bloqueados (`403`/`404`). |
| **E2-11** | Ejecución local automatizada (`docker compose up -d --build`) y persistencia tras reinicio | `analytics/images/superset/entrypoint.sh` + `analytics/superset/bootstrap_superset.py` + `./scripts/verify-persistence.sh` + `CA7` | `OK`: los 10 servicios alcanzan `Healthy`; Superset sirve `/health` desde el arranque y aprovisiona roles/RLS/dashboard en segundo plano cuando aparece el warehouse; la prueba automática reinicia metastore → Thrift → Superset y confirma tablas y dashboard. |
| **E2-12** | Optimización medida reproducible (≥3 corridas, equivalencia, plan `EXPLAIN`) | `analytics/benchmark/generate_dataset.py`, `run_benchmark.py`, `results_e2_12.json`, [`docs/RENDIMIENTO_OLAP.md`](RENDIMIENTO_OLAP.md), `test_benchmark_e2_12.py` (2) | `2/2 OK`: sobre `600,000` citas (semilla `20261205`, 5 corridas alternadas), mediana `489.21 ms → 310.57 ms` (**1.58×**, `-36.52 %`) con equivalencia exacta. |
| **R7** | Módulo SCD tipo 2 en `dim_profesional` (grupos de tres) | `analytics/tests/unit/test_scd2_profesional.py` (8 casos: especialidad, nombre, activo, frontera `[desde, hasta)`, clock skew, retorno `A→B→A`, profesional ausente y 7 invariantes de rechazo), `test_control_dataset_ca3_to_ca6.py` + Beeline real | `8/8 OK` + Beeline real (`P:1:1:v1` Medicina General `1,258` citas, `P:1:1:v2` Cardiologia `1` cita, intervalos contiguos sin solape). |

---

## 4. Trazabilidad a Criterios de Aceptación (`CA1`–`CA8`)

| Criterio | Cobertura automatizada y operativa | Estado |
|---|---|---|
| **CA1. Instalación limpia** | `./scripts/verify-persistence.sh`: asegura `docker compose up -d --build`, ejecuta la carga inicial si falta, reinicia `hive-metastore` → `spark-thrift-server` → `superset`, compara `COUNT(*)` de `v_citas` en sesión Beeline nueva y consulta el slug `medicitas-olap` en la metadata de Superset. | `OK`: 60 286 citas antes y después del reinicio; dashboard presente. |
| **CA2. Recorrido real** | `test_extraction_e2_1_to_3.py::test_e2_1_e2_2_lifecycle_changes_and_monotonic_version` (creación, cancelación, desenlace y reprogramación desde el OLTP) + actualización real de especialidad y cita verificada en Beeline. | Verificado (`4/4`) |
| **CA3. Repetición** | `test_control_dataset_ca3_to_ca6.py` (duplicado intra-lote + doble ejecución de `ctrl_inc_1` devolviendo `ya_aplicado` sin alterar hechos ni indicadores) y `test_generation.py::test_prepare_idempotente_con_el_mismo_lote`. | Verificado (`OK`) |
| **CA4. Recuperación** | `test_extraction_e2_1_to_3.py::test_e2_3_recoverable_batches_fault_injection_and_state_separation` (interrupción en escritura + concurrencia) y `test_control_dataset_ca3_to_ca6.py` (`fail_after=1`, permanencia de `publishing.json`, recuperación con `batch=None` sin perder citas ajenas). | Verificado (`OK`) |
| **CA5. Calidad y orden** | `test_control_dataset_ca3_to_ca6.py`, `test_olap_e2_4_e2_5.py` y `test_rejects_spark.py` (cuarentena Parquet con motivo y no reversión ante versión antigua `v1` tras `v2`). | Verificado (`OK`) |
| **CA6. Conciliación** | `test_control_dataset_ca3_to_ca6.py` concilia los 4 indicadores, periodo vacío (`2026-12`) y denominadores nulos contra los valores manuales de `EXPECTED_INDICATORS`; `test_superset_isolation_ca7.py` valida los 5 gráficos en Superset con `Cache-Control: no-store`. | Verificado (`OK`) |
| **CA7. Aislamiento** | `analytics/tests/test_superset_isolation_ca7.py` (12 pruebas con `clinica1`/`clinica2`/`clinica3`, filtros nativos, manipulación de parámetros y `extras.where`, no-caché, bloqueo `403` en SQL Lab/edición/`DELETE`, aislamiento de dashboard ajeno) y `test_superset_security_unit.py` (31). | Verificado (`12/12` + `31/31`) |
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

### Ejecución unificada (192 pruebas: 33 Etapa 1 + 159 Etapa 2)

```bash
# Todo el proyecto en un solo comando (levanta el stack, asegura carga inicial y corre 33 + 159 pruebas):
./scripts/test.sh
# En Windows PowerShell:
powershell -File scripts/test.ps1

# O construyendo y ejecutando las dos imágenes autocontenidas directamente con --network host:
docker build --target tests -t medicitas-tests . && docker run --rm --network host medicitas-tests
docker build -f analytics/images/airflow/Dockerfile --target olap-tests -t medicitas-olap-tests . \
  && docker run --rm --network host medicitas-olap-tests
```

### Ejecución modular por suite

```bash
# 1) Regresión Etapa 1 (33 pruebas C# xUnit: concurrencia, auth, RLS)
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests

# 2) Suite OLAP completa en un único pytest (159 pruebas: extracción, validación, Spark, DAG, SCD2, control, benchmark y CA7 Superset)
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm olap-tests
```
