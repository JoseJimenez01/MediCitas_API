# Informe de Pruebas — MediCitas

Resumen de las **192 pruebas automatizadas** del proyecto: **33** de Etapa 1 en `Project_MediCitas_API.Tests` y **159** de Etapa 2 OLAP en `analytics/tests/`, con trazabilidad a los requisitos funcionales (`RF1`–`RF21`), invariantes (`I1`–`I8`) y requisitos `E2-1`–`E2-12` / `CA1`–`CA8` / `R7`.

---

## 1. Cómo ejecutar las pruebas

Con la pila arriba (`docker compose up -d --build`):

```bash
./scripts/test.sh
# equivalente:
# docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests
# y después la suite OLAP unificada:
# docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm olap-tests
```

O construyendo y ejecutando las imágenes de pruebas directamente:

```bash
docker build --target tests -t medicitas-tests . && docker run --rm --network host medicitas-tests
docker build -f analytics/images/airflow/Dockerfile --target olap-tests -t medicitas-olap-tests . \
  && docker run --rm --network host medicitas-olap-tests
```

Resultado esperado:
```text
Passed!  - Failed:     0, Passed:    33, Skipped:     0, Total:    33 - Project_MediCitas_API.Tests.dll (net8.0)
```

---

## 2. Trazabilidad a Requisitos Funcionales (`RF1`–`RF21`)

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

## 3. Trazabilidad a Invariantes (`I1`–`I8`)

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

## 4. Etapa OLAP (`E2-1` a `E2-12`, `CA1`–`CA8` y `R7`)

El proyecto alcanza **192 pruebas automatizadas verificadas en verde** (**33** de Etapa 1 OLTP + **159** de Etapa 2 OLAP: `99` `pytest` en `olap-extractor`, `48` `unittest` PySpark/Airflow en `airflow` y `12` pruebas de integración `CA7` contra Apache Superset). La matriz completa con comandos reproducibles y tabla del conjunto pequeño de control está en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md#3-trazabilidad-de-etapa-2-e2-1e2-12-y-módulo-r7).

| Requisito | Qué verifica | Pruebas automatizadas |
|---|---|---|
| **E2-1** | Esquemas sin PII, versión monotónica y prohibición de borrado físico | `test_extraction_e2_1_to_3.py` (4), `test_extract_contracts_and_state.py` (16 casos Arrow/PII) |
| **E2-2** | Ventana `(from, cutoff]`, desempate por `cambio_seq` y concurrencia sin huecos | `test_extraction_e2_1_to_3.py::test_e2_1_e2_2_*`, `::test_e2_2_concurrent_writers_and_timestamp_ties_no_gaps` |
| **E2-3** | Lotes recuperables, SHA-256, fallos inyectados y separación `extraction`/`warehouse` | `test_extraction_e2_1_to_3.py::test_e2_3_*`, `test_validate.py` (21), `test_extract_contracts_and_state.py` (22 casos de estado/locks) |
| **E2-4** | Histórico + incremental, corte, huecos/obsoletos y reconstrucción solo de particiones afectadas | `test_olap_e2_4_e2_5.py` (5), `test_generation.py` (3), `test_transform_rules_spark.py` (traslado de mes) |
| **E2-5** | Deduplicación inter-ejecución, versión ganadora, cuarentena granular y zonas horarias | `test_olap_e2_4_e2_5.py` (5), `test_rejects_spark.py` (4), `test_transform_rules_spark.py` (18) |
| **E2-6** | DAG con 5 tareas, reintentos, parámetros, propagación de fallos y métricas JSONL | `test_dag.py` (6), `test_dag_failure.py` (1), `test_observability.py` (5) |
| **E2-7/8/9** | Modelo estrella Hive/Parquet, publicación con bloqueo/recuperación (`fail_after=1`), idempotencia y conciliación de 4 indicadores (incluyendo periodo vacío y denominadores nulos) | `test_control_dataset_ca3_to_ca6.py` + `control_dataset.py`, `docs/WAREHOUSE_OLAP.md#verificación` |
| **E2-10/11** | Sin PII, aprovisionamiento automático de Superset, roles mínimos `Clinica_1`..`Clinica_6`, RLS, `DASHBOARD_RBAC`, `NullCache` y pruebas `CA7` | `test_superset_security_unit.py` (31), `test_superset_isolation_ca7.py` (12 contra Superset activo) |
| **E2-12** | Generador parametrizable (volumen/semilla), benchmark ≥3 corridas alternadas, equivalencia y `EXPLAIN FORMATTED` | `test_benchmark_e2_12.py` (2), `docs/RENDIMIENTO_OLAP.md` |
| **R7 (SCD2)** | Versiones sin solapes en `dim_profesional`, asociación histórica por `creada_utc`, idempotencia, cambios de estado, frontera `[desde, hasta)` y clock skew | `test_scd2_profesional.py` (8), `test_control_dataset_ca3_to_ca6.py` |
| **CA1 (persistencia)** | Arranque limpio, carga inicial y supervivencia de tablas Hive y del dashboard tras reiniciar metastore, Thrift Server y Superset | `./scripts/verify-persistence.sh`: asegura el stack, carga si falta, reinicia en orden y compara el `COUNT(*)` de `v_citas` y el slug `medicitas-olap` en la metadata de Superset |

La prueba automática de CA1 se ejecutó correctamente con **60 286 citas** antes y después del reinicio; el reinicio debe hacerse en orden metastore → Thrift → Superset para evitar una carrera de conexión al metastore.

Recorrido completo: `./scripts/olap-e2e.sh` (advierte: modifica el OLTP de prueba).
