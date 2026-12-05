# Extracción por Lotes, Selección Incremental y Lotes Recuperables (E2-1, E2-2 y E2-3)

Este documento describe y justifica el módulo de **Origen e Ingesta Confiable** implementado para la Etapa 2 OLAP de MediCitas, cubriendo los requisitos **E2-1**, **E2-2**, **E2-3**, los controles de privacidad y menor privilegio (**E2-10**) y la evidencia del criterio **R1** (junto con `CA2` y `CA4`).

---

## 1. Datos de Origen y Esquemas de Extracción (E2-1 y E2-10)

### 1.1 Cambios mínimos no destructivos al OLTP

Definidos de forma idempotente en [`Project_MediCitas_API/MediCitas/Sql/003-olap-extraction.sql`](../Project_MediCitas_API/MediCitas/Sql/003-olap-extraction.sql) y aplicados automáticamente en el arranque por [`Database.cs`](../Project_MediCitas_API/MediCitas/Database.cs) sin alterar ninguna firma ni prueba de la Etapa 1:

1. **Versionamiento monotónico y rastreo de cambios en `cita`**:
   - `version INT NOT NULL DEFAULT 1` (`CHECK (version >= 1)`): inicia en `1` al insertar y se incrementa (`OLD.version + 1`) en cada `UPDATE` dentro de `fn_cita_before_update()`, en la **misma transacción de negocio**. Permite que el ETL aguas abajo resuelva registros atrasados sin revertir estados más recientes (`E2-5` / `E2-8`).
   - `actualizada_en TIMESTAMPTZ NOT NULL DEFAULT now()`: marca temporal de la última transición confirmada de la cita.
   - `cambio_seq BIGINT NOT NULL DEFAULT nextval('seq_cita_cambio')` (`UNIQUE`): secuencia global estrictamente monotónica asignada en cada `INSERT` y `UPDATE` de `cita` dentro de la misma transacción.
2. **Prohibición de borrado físico en `cita` (E2-1)**:
   - El trigger `trg_cita_sin_borrado` (`BEFORE DELETE ON cita`) rechaza cualquier `DELETE` físico con `SQLSTATE 42501` (`insufficient_privilege`). Cancelaciones y reprogramaciones se representan exclusivamente mediante estados (`cancelada`, `reprogramada`).
3. **Marca de cambio en `profesional`**:
   - `actualizado_en TIMESTAMPTZ NOT NULL DEFAULT now()` mantenida por `trg_profesional_before_update` para facilitar el seguimiento de atributos en SCD Tipo 2.
4. **Cuenta de permisos mínimos y exclusión estricta de PII (E2-10)**:
   - Rol `app_olap_extractor` asignado al usuario dedicado `medicitas_olap` (`OLAP_DB_USER` / `OLAP_DB_PASSWORD`, `NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`).
   - Tiene `REVOKE ALL` sobre **todas las tablas base** (`paciente`, `nota_clinica`, `registro_auditoria`, `usuario`, `cita`, `db_error`, etc.).
   - Únicamente posee `SELECT` sobre 4 vistas analíticas proyectadas (`v_olap_citas`, `v_olap_clinicas`, `v_olap_servicios`, `v_olap_profesionales`) y `EXECUTE` sobre `fn_olap_corte_citas()`.
   - **Nunca se extraen** `id_paciente`, identificaciones, teléfonos, correos, `token_sub`, direcciones IP ni notas clínicas.

### 1.2 Esquemas explícitos de extracción (`SCHEMA_VERSION = 1.0.0`)

Definidos en [`analytics/pipelines/olap/extract/schemas.py`](../analytics/pipelines/olap/extract/schemas.py) con `pyarrow.Schema` estricto (sin inferencia dinámica):

#### `citas.parquet` (vista `v_olap_citas` — extracción incremental)
| Columna | Tipo Parquet / Arrow | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Identificador del tenant (clínica) |
| `id_cita` | `int32` | No | Identificador de la cita dentro de la clínica |
| `id_cita_origen` | `int32` | Sí | Cita reprogramada de la que proviene (`RF10`) |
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

#### `clinicas.parquet` (vista `v_olap_clinicas` — snapshot)
| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clave de negocio de la clínica |
| `nombre` | `string` | No | Nombre de la clínica |
| `identificador` | `string` | No | Identificador único |
| `zona_horaria` | `string` | No | Zona horaria IANA (`America/Costa_Rica`, etc.) |

#### `servicios.parquet` (vista `v_olap_servicios` — snapshot)
| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clínica propietaria |
| `id_servicio` | `int32` | No | Clave de negocio del servicio |
| `id_especialidad` | `int32` | No | Identificador de especialidad |
| `especialidad` | `string` | No | Nombre de especialidad |
| `nombre` | `string` | No | Nombre del servicio |
| `duracion_min` | `int32` | No | Duración en minutos |

#### `profesionales.parquet` (vista `v_olap_profesionales` — snapshot)
| Columna | Tipo | Nulable | Descripción |
|---|---|---|---|
| `id_clinica` | `int32` | No | Clínica propietaria |
| `id_profesional` | `int32` | No | Clave de negocio del profesional |
| `nombre_profesional` | `string` | No | Nombre sintético del profesional (`usuario.nombre_usuario`) |
| `id_especialidad` | `int32` | No | Especialidad actual |
| `especialidad` | `string` | No | Nombre de la especialidad actual |
| `activo` | `bool` | No | Estado activo del usuario profesional |
| `actualizado_en_utc` | `timestamp[us, tz=UTC]` | No | Última actualización del registro profesional |

---

## 2. Selección Incremental, Corte Consistente y Punto de Control (E2-2)

### 2.1 Por qué no basta el máximo `id` ni `actualizada_en` por sí solo
- **Máximo `id_cita`:** pierde cualquier modificación posterior sobre citas ya existentes (cancelaciones, reprogramaciones o desenlaces `atendida`/`ausente`).
- **Solo `actualizada_en`:** varias filas modificadas en la misma transacción reciben idéntico `now()` en PostgreSQL (empate de timestamp), y una transacción abierta con `now()` anterior puede confirmar después de la lectura del lote (commit tardío), creando huecos silenciosos.

### 2.2 Estrategia implementada: ventana `(from_cambio_seq, cutoff_seq]` + corte `SHARE`
1. En cada extracción ([`analytics/pipelines/olap/extract/extractor.py`](../analytics/pipelines/olap/extract/extractor.py)), el extractor abre una transacción PostgreSQL e invoca `SELECT cutoff_seq, cutoff_ts, total_citas FROM fn_olap_corte_citas()`.
2. `fn_olap_corte_citas()` (`SECURITY DEFINER`) ejecuta `LOCK TABLE cita IN SHARE MODE`:
   - Espera a que terminen (`COMMIT` o `ROLLBACK`) todas las transacciones de escritura en vuelo sobre `cita`.
   - Pausa brevemente nuevas escrituras durante la lectura del delta (permitiendo lecturas simultáneas del OLTP), fijando `cutoff_seq = COALESCE(MAX(cambio_seq), 0)`.
3. En la misma transacción se consulta `v_olap_citas WHERE cambio_seq > from_seq AND cambio_seq <= cutoff_seq ORDER BY cambio_seq ASC` (con `from_seq = 0` en modo `initial`, y `from_seq = extraction.last_cambio_seq` en modo `incremental`), más las 3 vistas de dimensiones, y se cierra inmediatamente la transacción liberando el bloqueo.
4. **Garantías demostradas:**
   - **Sin pérdida de modificaciones:** toda actualización de estado en `cita` ejecuta `NEW.cambio_seq := nextval('seq_cita_cambio')`, moviendo la cita hacia la siguiente ventana incremental.
   - **Sin huecos por empates:** aunque dos cambios compartan el mismo microsegundo en `actualizada_en`, cada fila recibe un `cambio_seq` estrictamente único.
   - **Sin huecos por commits tardíos:** al drenar escrituras activas con `LOCK TABLE ... IN SHARE MODE` antes de fijar `cutoff_seq`, ninguna transacción abierta puede confirmar después un `cambio_seq <= cutoff_seq`.

### 2.3 Separación de puntos de control (`state/watermarks.json`)

El archivo persistido en `/opt/medicitas/olap/state/watermarks.json` (actualizado atómicamente vía `.tmp` + `fsync` + `os.replace`) separa explícitamente:
- **`extraction`**: `last_cambio_seq`, `last_actualizada_en_utc`, `last_batch_id`, `initial_cutoff_seq`, `initial_cutoff_ts_utc`. **Solo avanza después de escribir, releer, validar y promover atómicamente el lote crudo.**
- **`warehouse`**: `last_applied_batch_id`, `last_applied_cambio_seq`, `applied_batches`, `pending_batches`. Permite que la carga al warehouse (PySpark/Airflow) reintente lotes pendientes sin acoplarse al cursor de extracción.

---

## 3. Lotes Crudos Recuperables y Protocolo ante Fallas (E2-3)

Los archivos se almacenan en el volumen Docker persistente compartido `olap_data` montado en `/opt/medicitas/olap`:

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

### Protocolo de escritura atómica y validación
1. Todo lote se escribe inicialmente en `raw/.tmp_<batch_id>/` con un `_MANIFEST.json` preliminar en `status: "IN_PROGRESS"`.
2. Cada tabla se serializa en Parquet con compresión Snappy y esquema Arrow explícito, y se relee de disco verificando conteo exacto, esquema, rango `(from_cambio_seq, to_cambio_seq]`, unicidad de `cambio_seq` y hash **SHA-256**.
3. Solo al pasar todas las verificaciones se escribe `_MANIFEST.json` definitivo con `status: "COMPLETE"` (vía archivo temporal + `fsync` + `os.replace`) y se promueve atómicamente `.tmp_<batch_id>/` → `<batch_id>/` con `os.replace()`.
4. `validate_batch_directory()` y `list_ready_batches()` rechazan cualquier carpeta `.tmp_*`, cualquier lote sin `status == "COMPLETE"` o con discrepancia de conteo, esquema o SHA-256.
5. **Recuperación ante fallas:**
   - Falla durante escritura (`mid_write`) o antes de promover (`before_commit_dir`): el lote incompleto queda aislado en `.tmp_*`, el punto de control de extracción **no avanza**, y el siguiente reintento extrae desde el último corte seguro sin perder registros.
   - Falla tras promover el lote pero antes de persistir `watermarks.json` (`after_manifest_before_watermark`): el reintento relee desde el último punto de control seguro (se admiten relecturas idempotentes aguas abajo, nunca pérdidas silenciosas).
   - Todos los lotes completados se conservan íntegros en `raw/` para auditoría y reprocesamiento.

---

## 4. Comandos Reproducibles

Con la pila OLTP arriba (`docker compose up -d --build`):

```bash
# El servicio olap-extractor está tras el perfil `olap` y entra por
# analytics/pipelines/extractor_con_bloqueo.py, que mantiene `pipeline.lock`
# durante toda la extracción para no competir con la publicación.

# 1. Ejecutar extraccion historica inicial (corte desde cambio_seq = 0)
docker compose --profile olap run --build --rm olap-extractor --mode initial

# 2. Ejecutar extraccion incremental (solo citas nuevas o modificadas desde el ultimo corte)
docker compose --profile olap run --rm olap-extractor --mode incremental

# 3. Inspeccionar watermarks, lotes listos y lotes pendientes para el warehouse
docker compose --profile olap run --rm olap-extractor --list-batches

# 4. Ejecutar suite automatizada de verificacion (E2-1, E2-2, E2-3, E2-10, CA2 y CA4)
docker compose --profile olap run --rm --entrypoint pytest olap-extractor -v tests/test_extraction_e2_1_to_3.py
```
