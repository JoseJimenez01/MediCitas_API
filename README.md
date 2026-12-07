# MediCitas API — Servicio HTTP contenerizado con Docker Compose

Servicio REST de **gestión de citas médicas multi-clínica** en **ASP.NET Core 8** con persistencia en
**PostgreSQL**, caché de disponibilidad en **Redis**, autenticación delegada en **Keycloak** (JWT/OIDC, sin login propio) y
orquestación completa con **Docker Compose**.

El sistema completo se levanta con **un solo comando** y queda operativo sin pasos
manuales: el esquema y la semilla se cargan solos, el realm de Keycloak se importa solo y los healthchecks
ordenan el arranque.

```
┌────────────────────────  red Docker (Compose)  ────────────────────────┐
│                                                                        │
│   ┌──────────────┐   por nombre de servicio   ┌─────────────────────┐  │
│   │  api (app)   │ ◄────────────────────────► │  bd (PostgreSQL 16) │  │
│   │ :8080        │   bd:5432 (medicitasdb)    │ :5432  + volumen    │  │
│   └──┬────────┬──┘                            └─────────────────────┘  │
│      │        │ por nombre de servicio                                 │
│      │        │ redis:6379 (caché de disponibilidad RF7)               │
│      │        ▼                                                        │
│      │   ┌─────────────────────┐                                       │
│      │   │  redis (Redis 7.4)  │                                       │
│      │   │ :6379               │                                       │
│      │   └─────────────────────┘                                       │
│      │ por nombre de servicio                                          │
│      │ auth:8080 (OIDC: validación de JWT)                             │
│      ▼                                                                 │
│   ┌─────────────────────┐                                              │
│   │  auth (Keycloak 26) │  realm medicitas (importado al arrancar)     │
│   │ :8080 (host:8081)   │  client medicitas-api                        │
│   └─────────────────────┘                                              │
└────────────────────────────────────────────────────────────────────────┘
```

**Puertos publicados al host:** API en `http://localhost:8080`, Keycloak en
`http://localhost:8081`, PostgreSQL en `localhost:5432`, Spark Master UI en
`http://localhost:8082`, Airflow en `http://localhost:8085`, Apache Superset en
`http://localhost:8088` y Spark Thrift Server en `localhost:10000`.

**Versiones fijadas y recursos medidos de referencia:** PostgreSQL `16-alpine`, Redis `7.4-alpine`, Keycloak `26.0.8`, .NET `8.0`, Spark `3.5.10`, Hive Metastore `3.1.3`, Apache Superset `4.1.1` y Apache Airflow `3.4.0`. Validado en host Linux con `16 vCPU` y `15.32 GiB` de RAM (Spark local con `local[2]`).

Documentación complementaria: [`docs/COMANDOS.md`](docs/COMANDOS.md) (comandos), [`docs/INFORME_PRUEBAS.md`](docs/INFORME_PRUEBAS.md) (trazabilidad Etapa 1 y Etapa 2), [`docs/CONFIGURACION_Y_DESISIONES.md`](docs/CONFIGURACION_Y_DESISIONES.md) (configuración y decisiones), [`docs/DISENO.md`](docs/DISENO.md) (diseño de la base de datos), [`docs/ANALITICA.md`](docs/ANALITICA.md), [`docs/OLAP.md`](docs/OLAP.md), [`docs/EXTRACCION_OLAP.md`](docs/EXTRACCION_OLAP.md), [`docs/WAREHOUSE_OLAP.md`](docs/WAREHOUSE_OLAP.md), [`docs/projectArchtitecture.md`](docs/projectArchtitecture.md) (diagrama OLTP ↔ OLAP) y [`docs/RENDIMIENTO_OLAP.md`](docs/RENDIMIENTO_OLAP.md) (stack analítico y optimización medida).

---

## 1. Reproducibilidad

### 1.1 Requisitos previos

- **Docker** con el plugin **Docker Compose** (v2).
- Ningún otro requisito para el arranque: las imágenes propias (API, `superset`, `airflow` y
  `olap-extractor`) se construyen desde sus Dockerfiles del repositorio, y el resto son imágenes
  oficiales (`postgres`, `redis`, `quay.io/keycloak/keycloak`, `apache/spark` y `apache/hive`) que
  se descargan automáticamente.
- Para **correr las pruebas** se puede usar directamente la etapa `tests` del `Dockerfile` o el **.NET SDK 8** local ([`docs/COMANDOS.md`](docs/COMANDOS.md)).

---

### 1.2 Puesta en marcha

**Previo (una sola vez):**

```bash
cp .env.example .env     # y ajustar valores si se desea (los de ejemplo funcionan)
```

**Arrancar el sistema completo:**

```bash
docker compose up -d --build
```

Este único comando:

1. crea la red, los **volúmenes** (`postgres_data`, `olap_data`, `olap_publication`, `superset_home`, `airflow_home`) y los servicios (`bd`, `redis`, `auth`, `api`, Spark, Hive Metastore, Superset y Airflow). `olap-extractor` y `warehouse` están tras el perfil `olap`;
2. inicia **PostgreSQL** y **Redis** y espera a que estén sanos;
3. inicializa la base `keycloakdb` (script `db/init`) e inicia **Keycloak**, que importa
   el realm versionado `keycloak/realm-export.json` (`--import-realm`);
4. cuando sus dependencias están sanas, inicia la **API**, que carga `001-schema.sql` y `002-seed.sql`
   si la base está vacía y arranca escuchando en `:8080`.

La verificación de los servicios, la obtención de tokens, la ejecución de pruebas, la comprobación de la persistencia y el apagado del sistema están documentados en [`docs/COMANDOS.md`](docs/COMANDOS.md).

También se incluye el script reproducible [`scripts/demo-ciclo-cita.sh`](scripts/demo-ciclo-cita.sh) y la colección de peticiones [`docs/medicitas.http`](docs/medicitas.http) para demostrar de punta a punta el ciclo de una cita (`RF7`–`RF11`, `RF17`, `RF19`, `I5`, `I8`).

---

## 2. Parte OLTP

Esta parte describe el servicio transaccional: el contrato de rutas HTTP, el diseño de la base de
datos (multi-tenancy con columna discriminadora y RLS) y el informe de pruebas automatizadas.

### 2.1 Contrato de rutas

#### Salud y disponibilidad (abiertas, sin token)

| Método | Ruta | Descripción | Respuesta |
|---|---|---|---|
| `GET` | `/health` | **Liveness**. No toca la base de datos. | `200` `{"status":"healthy"}` |
| `GET` | `/ready` | **Readiness**. Verifica la conexión a PostgreSQL y Redis. | `200` `{"status":"ready"}` o `503` |

#### Rutas del dominio MediCitas (`/api/*`, requieren JWT Bearer)

Todas las rutas bajo `/api` devuelven `401 Unauthorized` si falta el token o es inválido, y `403 Forbidden` si el rol o la clínica del usuario no están autorizados.

| Método | Ruta | Roles permitidos | Entrada | Salida | Respuestas |
|---|---|---|---|---|---|
| `GET` | `/api/yo` | Todos los roles | — | `{ id, clinicaId, idRol, rol, nombreUsuario, correo, activo, profesionalId, tokenSub }` | `200` / `401` / `403` |
| `POST` | `/api/clinicas` | `platform-admin` | `{ nombre, identificador, zonaHoraria, nombreAdministrador, correoAdministrador?, administradorNombreUsuario?, administradorPassword? }` | `{ id, nombre, cedulaJuridica, zonaHoraria, administrador }` | `201` / `400` / `403` / `409` |
| `GET` | `/api/usuarios` | `clinic-admin` | — | `[ { id, idClinica, idRol, rolNombre, nombreUsuario, correo, tokenSub, activo } ]` | `200` / `403` |
| `POST` | `/api/usuarios` | `clinic-admin` | `{ nombre, rol, activo?, correo?, nombreUsuario?, password? }` | `{ id, idClinica, idRol, rol, nombreUsuario, correo, tokenSub, activo }` | `201` / `400` / `403` / `409` |
| `PUT` | `/api/usuarios/{id}` | `clinic-admin` | `{ identidad?, nombre, rol, activo, correo? }` | `{ id, idClinica, idRol, rol, activo }` | `200` / `400` / `404` |
| `DELETE` | `/api/usuarios/{id}` | `clinic-admin` | — | Sin cuerpo | `204` / `404` |
| `GET` | `/api/servicios` | `clinic-admin`, `reception`, `professional` | — | `[ { id, idClinica, idEspecialidad, especialidad, nombre, duracionMin } ]` | `200` |
| `POST` | `/api/servicios` | `clinic-admin` | `{ nombre, duracionMinutos, especialidad?, idEspecialidad? }` | `{ id, idClinica, idEspecialidad, nombre, duracionMin }` | `201` / `400` / `409` |
| `PUT` | `/api/servicios/{id}` | `clinic-admin` | `{ nombre, duracionMinutos, especialidad?, idEspecialidad? }` | `{ id, idClinica, idEspecialidad, nombre, duracionMin }` | `200` / `400` / `404` |
| `GET` | `/api/profesionales` | `clinic-admin`, `reception`, `professional` | — | `[ { id, idClinica, idUsuario, nombreUsuario, idEspecialidad, especialidad, servicios } ]` | `200` |
| `POST` | `/api/profesionales` | `clinic-admin` | `{ usuarioId, especialidad?, idEspecialidad?, servicios? }` | `{ id, idClinica, idUsuario, idEspecialidad, servicios }` | `201` / `400` / `409` |
| `POST` | `/api/profesionales/{id}/servicios/{service}` | `clinic-admin` | — | Sin cuerpo | `204` / `404` |
| `DELETE` | `/api/profesionales/{id}/servicios/{service}` | `clinic-admin` | — | Sin cuerpo | `204` / `404` |
| `GET` | `/api/profesionales/{id}/horarios` | `clinic-admin`, `professional` (propio) | — | `[ { id, idClinica, idProfesional, dia, horaInicio, horaFin } ]` | `200` / `403` |
| `POST` | `/api/profesionales/{id}/horarios` | `clinic-admin`, `professional` (propio) | `{ diaSemana, inicio, fin }` | `{ id, idClinica, idProfesional, dia, horaInicio, horaFin }` | `201` / `400` / `409` |
| `DELETE` | `/api/horarios/{id}` | `clinic-admin`, `professional` (propio) | — | Sin cuerpo | `204` / `403` / `404` |
| `GET` | `/api/profesionales/{id}/bloqueos` | `clinic-admin`, `professional` (propio) | — | `[ { id, idClinica, idProfesional, idServicio, horaInicio, horaFin, motivo } ]` | `200` / `403` |
| `POST` | `/api/profesionales/{id}/bloqueos` | `clinic-admin`, `professional` (propio) | `{ inicio, fin, motivo, servicioId? }` | `{ bloqueo, cantidadConflictos, conflictos }` | `201` / `400` |
| `GET` | `/api/bloqueos/{id}/conflictos` | `clinic-admin`, `reception`, `professional` | — | `[ { idCita, idPaciente, paciente, horaInicio, horaFin, estado } ]` | `200` / `404` |
| `DELETE` | `/api/bloqueos/{id}` | `clinic-admin`, `professional` (propio) | — | Sin cuerpo | `204` / `403` / `404` |
| `GET` | `/api/disponibilidad` | `clinic-admin`, `reception`, `professional` | Query: `?profesionalId=&servicioId=&fecha=` | `{ profesionalId, servicioId, fecha, cacheHit, espacios: [{ profesionalId, inicio, fin }] }` | `200` / `400` / `404` |
| `GET` | `/api/disponibilidad/servicios/{id}` | `clinic-admin`, `reception`, `professional` | Query: `?desde=&hasta=` (máx. 61 días) | `[ { idProfesional, profesional, fecha, espacios } ]` | `200` / `400` / `404` |
| `GET` | `/api/pacientes` | `clinic-admin`, `reception`, `professional` | Query: `?texto=` | `[ { id, idClinica, identificacion, nombre, fechaNacimiento } ]` | `200` / `403` |
| `GET` | `/api/pacientes/{id}` | `clinic-admin`, `reception`, `professional` | — | `{ id, idClinica, identificacion, nombre, fechaNacimiento, telefono, correo }` | `200` / `404` |
| `POST` | `/api/pacientes` | `clinic-admin`, `reception` | `{ identificacion, nombre, fechaNacimiento, contacto?, telefono?, correo? }` | `{ id, idClinica, identificacion, nombre, fechaNacimiento, telefono, correo }` | `201` / `400` / `409` |
| `PUT` | `/api/pacientes/{id}` | `clinic-admin`, `reception` | `{ identificacion, nombre, fechaNacimiento, contacto?, telefono?, correo? }` | `{ id, idClinica, identificacion, nombre, fechaNacimiento, telefono, correo }` | `200` / `400` / `404` |
| `GET` | `/api/pacientes/{id}/historial` | `clinic-admin`, `reception`, `professional` | — | `[ { id, horaInicio, horaFin, estado, profesional, servicio } ]` | `200` |
| `POST` | `/api/citas` | `clinic-admin`, `reception` | `{ pacienteId, profesionalId, servicioId, inicio }` | Objeto cita completo (`id`, `estado`, `horaInicio`, `horaFin`, ...) | `201` / `400` / `409` |
| `GET` | `/api/citas/{id}` | `clinic-admin`, `reception`, `professional` (propia) | — | `{ id, idClinica, idPaciente, idProfesional, idServicio, estado, horaInicio, horaFin, ... }` | `200` / `403` / `404` |
| `POST` | `/api/citas/{id}/reprogramar` | `clinic-admin`, `reception` | `{ profesionalId?, servicioId?, inicio }` | Nueva cita creada (la anterior pasa a `reprogramada`) | `200` / `400` / `409` |
| `POST` | `/api/citas/{id}/cancelar` | `clinic-admin`, `reception` | `{ motivo }` | Cita actualizada en estado `cancelada` | `200` / `400` / `409` |
| `POST` | `/api/citas/{id}/desenlace` | `clinic-admin`, `reception`, `professional` (propia) | `{ estado: "atendida" \| "ausente" }` | Cita actualizada en estado `atendida` o `ausente` | `200` / `400` / `403` / `409` |
| `POST` | `/api/citas/{id}/nota` | `professional` (autor de la cita) | `{ contenido }` | `{ id, idCita, idProfesional, contenido }` | `201` / `400` / `403` / `409` |
| `GET` | `/api/citas/{id}/nota` | `professional` | — | `{ id, idClinica, idCita, idProfesional, contenido, fechaCreacion }` | `200` / `404` |
| `GET` | `/api/agenda` | `clinic-admin`, `reception`, `professional` (propia) | Query: `?fecha=&profesionalId=` | `[ { id, horaInicio, horaFin, estado, paciente, profesional, servicio } ]` | `200` / `400` / `403` |
| `GET` | `/api/estadisticas/citas` | `clinic-admin`, `reception` | Query: `?desde=&hasta=` | `[ { estado, total } ]` | `200` / `400` |
| `GET` | `/api/auditoria` | `clinic-admin` | Query: `?usuarioId=&pacienteId=&desde=&hasta=` | `[ { id, estampaDeTiempo, idUsuario, nombreUsuario, idPaciente, accion, infoUsada, ip } ]` | `200` / `403` |

> **Desenlaces explícitos de la reserva (`POST /api/citas`):**
> - **Concedida (`201 Created`):** se crea la cita en estado `reservada`, se calcula `horaFin` según `servicio.duracion_min` y se invalida la caché del profesional en Redis.
> - **Espacio ya tomado (`409 Conflict`):** las restricciones GiST (`I1` profesional o `I2` paciente) detectan un solape concurrente o previo (`SQLSTATE 23P01`).
> - **Solicitud inválida (`400 Bad Request`):** datos faltantes, fecha en el pasado, profesional no habilitado para el servicio (`RF4`), horario fuera de jornada o dentro de un bloqueo (`I3`).

---

### 2.2 Diseño de la base de datos

El diseño está en PostgreSQL 15+ y se instala con `001-schema.sql` junto con los datos semilla en `002-seed.sql`. El detalle del diccionario de datos y planes de ejecución está en [`docs/DISENO.md`](docs/DISENO.md).

**Diseño de la base de datos**

El siguiente diagrama representa el diseño de la base de datos de forma visual:
![Diagrama de la base de datos](docs/imgs/database_diagram.png)

**Estrategias de aislamiento entre clínicas**

Cada clínica es un tenant y sus datos no deben ser accesibles desde otra. Hay tres formas de lograrlo:

- **Esquema por tenant:** cada clínica tiene su propio esquema con copias de todas las tablas. Aísla bien, pero cada cambio de estructura debe replicarse en todos los esquemas, y el mantenimiento, las migraciones y el catálogo de objetos crecen con la cantidad de clínicas.
- **Columna discriminadora:** todas las clínicas comparten las mismas tablas y cada fila lleva el `id_clinica` al que pertenece. Hay una sola estructura que mantener, sin importar cuántas clínicas existan, pero el aislamiento depende de filtrar siempre por esa columna.
- **Row-Level Security (RLS):** mecanismo de PostgreSQL que aplica políticas por fila y obliga a la base a filtrar, aunque la consulta olvide el `WHERE`. No es una alternativa a la columna discriminadora: la refuerza.

**Se eligió la columna discriminadora**, porque el esquema por tenant puede volverse difícil de mantener cuando crece el número de clínicas.

**Multi-tenancy en el schema**

- `clinica.id` es el tenant. Toda tabla propia de una clínica lleva `id_clinica NOT NULL` y usa PK compuesta `(id_clinica, id)`.
- Las FK entre tablas del tenant también son compuestas, así la base impide referenciar datos de otra clínica (por ejemplo, una cita con un paciente ajeno).
- Son globales, sin `id_clinica`: `clinica`, `rol` y `especialidad`. `usuario` tiene PK simple, porque el administrador de plataforma no pertenece a ninguna clínica (`id_clinica` nulo).
- **Desnormalización deliberada:** `id_clinica` se repite en las tablas hijas aunque podría deducirse por JOIN. Esto rompe la 3FN a propósito, para filtrar por tenant sin subconsultas, indexar por tenant y aplicar el RLS directamente sobre cada tabla. La redundancia no puede quedar inconsistente: las FK compuestas obligan a que el `id_clinica` de la fila hija coincida con el de su padre.

**Módulo adicional: RLS**

El módulo adicional implementado es el Row-Level Security:

- El backend fija el tenant y el rol al inicio de cada transacción: `SET LOCAL ROLE <rol>; SELECT set_config('app.id_clinica', '<id>', TRUE);`, tomados del token ya validado.
- Todas las tablas con `id_clinica` (más `usuario` y `clinica`) tienen RLS activado y forzado, con una política que exige `id_clinica = app_id_clinica()` al leer y al escribir. Sin contexto definido no se ve ni se escribe ninguna fila.
- Se definen roles de base de datos con menor privilegio alineados a la matriz (`app_plataforma`, `app_admin_clinica`, `app_recepcion`, `app_profesional`, agrupados en `app_medicitas`).
- La bitácora `registro_auditoria` solo admite `INSERT` y `SELECT`.

**Trade-off del multi-tenancy y el RLS**

Frente al esquema por tenant, la columna discriminadora mantiene un único esquema `public` (migraciones simples y catálogo constante, sin importar cuántas clínicas existan), pero deja el aislamiento en manos de que cada consulta incluya `WHERE id_clinica = ...`. El RLS elimina ese riesgo al forzar el filtrado en el propio motor con `FORCE ROW LEVEL SECURITY`, a cambio de dos costos: la desnormalización deliberada de repetir `id_clinica` en las tablas hijas (rompe la 3FN, pero permite PK/FK compuestas e indexar por tenant) y la obligación de fijar el contexto en cada transacción (`SET LOCAL ROLE` + `set_config('app.id_clinica', ...)`), ya que sin él no se ve ni se escribe ninguna fila. Según la medición de [`docs/DISENO.md`](docs/DISENO.md#3-multi-tenancy-y-módulo-adicional-rls) sobre 55.943 citas, no hay sobrecosto apreciable: la política usa el mismo índice `ix_cita_agenda_clinica` y los mismos 100 buffers (0.111 ms con RLS frente a 0.394 ms sin él), porque `app_id_clinica()` es `STABLE` y se evalúa una sola vez por consulta.

---

### 2.3 Informe de pruebas

Esta sección presenta de forma resumida el informe de pruebas del servicio: las **33 pruebas automatizadas** y su trazabilidad a los requisitos funcionales (`RF1`–`RF21`) y a los invariantes (`I1`–`I8`). El detalle completo está en [`docs/INFORME_PRUEBAS.md`](docs/INFORME_PRUEBAS.md) y el informe original en [`docs/PRUEBAS.md`](docs/PRUEBAS.md).

---

## 3. Parte OLAP

Todo el stack analítico está centralizado en [`analytics/`](analytics/README.md).
La guía canónica es [`docs/OLAP.md`](docs/OLAP.md); el detalle por etapa está en
[`docs/EXTRACCION_OLAP.md`](docs/EXTRACCION_OLAP.md),
[`docs/WAREHOUSE_OLAP.md`](docs/WAREHOUSE_OLAP.md) y
[`docs/ANALITICA.md`](docs/ANALITICA.md).

### 3.1. Diagrama de arquitectura (OLAP)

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

El DAG `analytics/dags/medicitas_olap.py` encadena las cinco fases. La CLI con
`--profile olap` sigue disponible para extracciones manuales, backfill y `--recover`,
pero la ruta normal es el DAG (ver [`docs/OLAP.md`](docs/OLAP.md)).

### 3.2. Esquemas de extracción

Cuatro Parquet (`citas`, `clinicas`, `servicios`, `profesionales`) con esquema Arrow
explícito `1.0.0`, `_MANIFEST.json` con SHA-256 y conteos, y cero columnas PII.
Definidos en `analytics/pipelines/extract/schemas.py`.

### 3.3. Modelo dimensional, SCD tipo 2 y su diccionario

- **Tabla de hechos:** `fact_cita`.
- **Dimensiones:** `dim_clinica`, `dim_profesional`, `dim_servicio` y `dim_fecha`.
- **`dim_profesional` (SCD tipo 2):**
  - Clave sustituta: `P:<clinica>:<prof>:v<version_dim>`.
  - Intervalos semiabiertos `[vigente_desde, vigente_hasta)` sin solapes.
  - Asociación histórica por `creada_utc`, con límite de correcciones retroactivas documentado.
- **Vistas:** `v_citas` y `v_ultima_carga`.
- **Diccionario completo:** [`docs/WAREHOUSE_OLAP.md`](docs/WAREHOUSE_OLAP.md#modelo-dimensional).

### 3.4. Descripción del DAG

- **Motor:** Airflow 3.4 en modo `standalone`, con `analytics/dags` montado como `/opt/airflow/dags`.
- **Tareas (5):** `extraer`, `validar`, `transformar_spark`, `cargar` y `verificar`, con reintentos.
- **Parámetros por `conf`:** `batch_id`, `modo` y periodo.
- **Programación:** `@hourly`, con `catchup=False` y `max_active_runs=1` para no competir por `olap_data`.
- **Registro por ejecución:** conteos, tiempos, indicadores y estado en `analytics/metrics/dag_runs.jsonl`.

### 3.5. Fórmulas de indicadores

- **Citas por estado y periodo.**
- **Ausentismo:** `100 × ausentes / (atendidas + ausentes)`.
- **Cancelación:** `100 × canceladas / (reservadas + atendidas + ausentes + canceladas)`.
- **Anticipación:** en horas.
- **SQL:** `analytics/sql/indicadores.sql`.

### 3.6. Justificación de las decisiones

- Metastore Derby embebido (sin segundo PostgreSQL).
- Metadatos de Superset en SQLite.
- Spark 3.5.10 como único motor de consulta.
- Gate de Thrift y configuración de Superset integrados en el Compose base.
- La API ya no depende de los servicios analíticos.
- Detalles en [`docs/ANALITICA.md`](docs/ANALITICA.md).

### 3.7. Particionamiento y ubicaciones Parquet

- **Partición:** `fact_cita` por `mes_atencion` (calendario local de la clínica).
- **Publicación:** cada generación nueva se escribe en `analytics/warehouse/` (`/opt/warehouse`) y cambia la ubicación de la tabla en el catálogo.

### 3.8. Validaciones de integridad y protocolo de publicación y recuperación

- **Validación previa:** hashes, esquemas, conteos, nulos, claves duplicadas y foreign keys antes de publicar.
- **Filas rechazadas:** se conservan en `/opt/warehouse/rejects/<lote>/` con regla y motivo.
- **Dimensiones no disponibles:** una cita cuya clínica, profesional o servicio no exista en el corte se cuarentena con la regla `fk_*`; no se inventa una clave sustituta ni se publica un hecho huérfano.
- **Registro por ejecución:** cantidades leídas, válidas, rechazadas y aplicadas.
- **`publishing.json`:** progreso por partición.
- **`queries.lock`:** bloquea lecturas nuevas mientras se cambian ubicaciones.
- **`--recover`:** reanuda una publicación interrumpida.

### 3.9. Corte inicial/incremental, idempotencia, orden, fallas y política de aislamiento

- **Ventana incremental:** `(from_cambio_seq, cutoff_seq]` con `LOCK TABLE cita IN SHARE MODE`; evita huecos por commits tardíos y empates de timestamp.
- **Puntos de control:** `extraction` y `warehouse`, independientes; repetir un lote es idempotente y un corte obsoleto se descarta sin revertir el estado publicado.
- **Apache Superset:** `analytics/superset/bootstrap_superset.py` aprovisiona automáticamente:
  - Dashboard `medicitas-olap`.
  - Roles mínimos de `Clinica_1` a `Clinica_6` (sin SQL Lab ni permisos de edición).
  - Cuentas locales de `clinica1` a `clinica6`.
  - Reglas RLS `id_clinica = <id>` sobre `v_citas`.
  - `DASHBOARD_RBAC = True` y `NullCache` con `Cache-Control: no-store`.

### 3.10. Matriz requisito, prueba y evidencia

- **Etapa 1:** de `RF1` a `RF21` y de `I1` a `I8`; 33 pruebas automatizadas.
- **Etapa 2:** de `E2-1` a `E2-12`, de `CA1` a `CA8` y `R7`; 159 pruebas automatizadas.
- **Total:** **192 pruebas automatizadas** (33 de Etapa 1 + 159 de Etapa 2), más el conjunto pequeño de control.
- **Comandos unificados:** `./scripts/test.sh` y `medicitas-olap-tests`.
- **Trazabilidad completa:** [`docs/INFORME_PRUEBAS.md`](docs/INFORME_PRUEBAS.md) y [`docs/PRUEBAS.md`](docs/PRUEBAS.md).
- **Detalles por etapa:** [`docs/EXTRACCION_OLAP.md`](docs/EXTRACCION_OLAP.md) y [`docs/WAREHOUSE_OLAP.md`](docs/WAREHOUSE_OLAP.md#verificación).
- **Recorrido operativo:** [`scripts/olap-e2e.sh`](scripts/olap-e2e.sh).

### 3.11. Informe de rendimiento: condiciones, datos, resultados y limitaciones

- **Experimento:** optimización medida reproducible (`E2-12` / `R6`), con conjunto sintético parametrizable (volumen y semilla).
- **Ubicación:** `analytics/benchmark/` (`generate_dataset.py`, `run_benchmark.py` y datos crudos en `results_e2_12.json`).
- **Condiciones del informe:** condiciones controladas, plan físico `EXPLAIN FORMATTED`, 5 ejecuciones alternadas por variante, verificación exacta de equivalencia y análisis de caché, calentamiento, dispersión y limitaciones. Detalles en [`docs/RENDIMIENTO_OLAP.md`](docs/RENDIMIENTO_OLAP.md).
- **Datos:** 600 000 citas, 12 particiones mensuales, semilla `20261205`.
- **Resultado:** activar la poda estática de particiones por `mes_atencion` redujo la mediana de `489.21 ms` a `310.57 ms` (**1.58×**, reducción del **36.52 %**), con resultados idénticos.
- **Aplicación:** la optimización quedó en `analytics/sql/indicadores.sql` y `analytics/dags/medicitas_olap.py`.

---

## 4. Estructura del repositorio

```
.
├── analytics/                              # único lugar del stack analítico (antes olap/ + e2-07-09/)
│   ├── benchmark/                          # generador sintético y benchmark reproducible E2-12
│   ├── dags/                               # DAG medicitas_olap (montado en /opt/airflow/dags)
│   ├── images/                             # Dockerfiles: Airflow (target olap-tests), Superset y extractor
│   ├── metastore/                          # catálogo Derby embebido (generado, no versionar)
│   ├── metrics/                            # observabilidad del DAG
│   │   └── dag_runs.jsonl                  # una línea por ejecución (conteos, tiempos, indicadores)
│   ├── pipelines/                          # fases del pipeline OLAP y núcleo compartido
│   │   ├── config.py                       # rutas y constantes compartidas
│   │   ├── observability.py                # escritura/lectura del JSONL de ejecuciones
│   │   ├── spark.py                        # sesión Spark compartida por el DAG
│   │   ├── requirements.txt                # dependencias de ejecución (psycopg, pyarrow)
│   │   ├── cli/                            # punto de entrada manual de publicación
│   │   ├── extract/                        # extracción incremental (E2-1 a E2-3)
│   │   ├── load/                           # publicación atómica, journal y bloqueos
│   │   ├── transform/                      # modelo dimensional, SCD2, rechazos y generación
│   │   └── validate/                       # validación pura de manifiestos y ventanas (sin Spark)
│   ├── sql/                                # catálogo Hive (SCD2) e indicadores (poda por mes_atencion)
│   ├── superset/                           # configuración, bootstrap RLS/RBAC y dashboard
│   ├── tests/                              # 159 pruebas OLAP (unitarias, Spark, control y CA7 Superset)
│   │   └── unit/                           # contratos, Spark, DAG, SCD2, benchmark y conjunto de control
│   ├── thrift/                             # gate de publicación + arranque del Thrift Server
│   ├── warehouse/                          # tablas gestionadas de Hive y rechazos (generado)
│   └── README.md                           # arquitectura, comandos y estado del pipeline
├── db/
│   └── init/
│       └── 01-keycloak-db.sql              # base exclusiva de Keycloak (1er arranque del volumen)
├── diagramas/                              # dibujo editable del proyecto
│   └── etapa2-arquitectura.excalidraw      # vista general OLTP ↔ OLAP en Excalidraw
├── docs/
│   ├── imgs/                               # diagrama de la base de datos
│   ├── ANALITICA.md                        # stack analítico: Spark, Hive, Superset y Airflow
│   ├── COMANDOS.md                         # arranque, verificación, pruebas, persistencia y apagado
│   ├── CONFIGURACION_Y_DESISIONES.md       # entorno, autenticación y decisiones Docker/Compose
│   ├── DAG_OLAP.md                         # informe del DAG
│   ├── DISENO.md                           # diseño del modelo, multi-tenancy, RLS, caché e índices
│   ├── EXTRACCION_OLAP.md                  # extracción, selección incremental y lotes recuperables
│   ├── INFORME_PRUEBAS.md                  # trazabilidad completa Etapa 1 + Etapa 2 y conjunto de control
│   ├── medicitas.http                      # colección de peticiones de la API
│   ├── OLAP.md                             # punto de entrada del pipeline analítico
│   ├── PRUEBAS.md                          # informe de pruebas automatizadas (192 pruebas)
│   ├── RENDIMIENTO_OLAP.md                 # informe de optimización medida (E2-12 / R6)
│   └── WAREHOUSE_OLAP.md                   # modelo dimensional, SCD tipo 2, Superset y recuperación
├── k8s/
│   ├── base/                               # manifiestos: namespace, BD, Redis, API y Keycloak
│   ├── overlays/
│   │   └── local/                          # clúster kind, NodePort y secrets.env.example
│   └── tests/                              # Job de pruebas de integración
├── keycloak/
│   └── realm-export.json                   # realm de Keycloak importado al arrancar
├── Project_MediCitas_API/                  # servicio ASP.NET Core 8
│   ├── Auth/
│   │   └── KeycloakClaimsTransformation.cs # roles de Keycloak → ClaimTypes.Role
│   ├── MediCitas/                          # controladores, acceso a SP_*, caché Redis y SQL
│   ├── Properties/                         # launchSettings.json
│   ├── appsettings.Development.json
│   ├── appsettings.json
│   ├── Program.cs                          # config, auth JWT, /health, /ready, Redis
│   ├── Project_MediCitas_API.csproj
│   └── Project_MediCitas_API.sln
├── Project_MediCitas_API.Tests/            # pruebas unitarias y de integración
│   ├── Integration/
│   │   └── MedicalIntegrationTests.cs
│   ├── Unit/
│   │   ├── KeycloakDirectoryTests.cs
│   │   └── MedicalSecurityTests.cs
│   └── Project_MediCitas_API.Tests.csproj
├── scripts/                                # arranque, pruebas, demo y despliegue k8s/OLAP
│   ├── api-entrypoint.sh                   # inicialización idempotente de la API
│   ├── demo-ciclo-cita.sh                  # demo RF7–RF11 del ciclo de una cita
│   ├── k8s-down.ps1 / k8s-down.sh            # bajar el clúster kind
│   ├── k8s-test.ps1 / k8s-test.sh            # pruebas en Kubernetes
│   ├── k8s-up.ps1 / k8s-up.sh                # levantar el clúster kind
│   ├── olap-e2e.ps1 / olap-e2e.sh            # recorrido completo OLTP → OLAP → Superset
│   ├── verify-persistence.ps1 / .sh          # CA1: tablas y dashboard tras reiniciar
│   └── test.ps1 / test.sh                   # suite completa (33 C# + 159 OLAP)
├── .dockerignore                           # excluye de la imagen lo que no corresponde
├── .env.example                            # plantilla de configuración (versionada)
├── .gitattributes                          # normalización de finales de línea
├── .gitignore                              # .env, bin/obj, etc. fuera del repositorio
├── AGENTS.md                               # convenciones y comandos del repositorio
├── docker-compose.tests.yml                # configuración del perfil de pruebas
├── docker-compose.yml                      # orquestación del stack
├── Dockerfile                              # imagen de la API y etapa tests
└── README.md
```

---

## 5. Declaración de uso de IA

Se utilizó inteligencia artificial como apoyo puntual para desarrollar y revisar algunas tareas específicas del proyecto:

### [Josimar Araya](https://github.com/JosimarAS)

- Revisión del código: La usé como apoyo para comparar lo que ya se había implementado con el enunciado e identificar qué requisitos faltaba cubrir o comprobar
- Validación del funcionamiento: Para revisar el flujo general y plantear y ejecutar pruebas puntuales, como repetir una carga o comprobar la recuperación después de una interrupción
- Corrección de errores: Para analizar fallas y generar ajustes puntuales, como corregir los filtros que agrupaban registros con el mismo nombre y mostrar la hora registrada de la última carga
- Integración con el repositorio: Principalmente para revisar la compatibilidad con los cambios de mis compañeros de forma más rápida, ajustar el código al formato del proyecto y subirlo sin romper nada

### [Franco Rojas](https://github.com/frarojas)
- **Etapa 1:** Apoyo en la conexión del backend con los procedimientos almacenados de PostgreSQL (`SP_*`) y el manejo de la caché en Redis, adaptación puntual de pruebas automatizadas y revisión de formato en documentación Markdown.
- **Etapa 2:** Apoyo en la revisión y estructuración del extractor incremental (`003-olap-extraction.sql`, `analytics/pipelines/extract/`), el módulo SCD tipo 2 en `dim_profesional`, la automatización de roles y reglas RLS en Apache Superset (`bootstrap_superset.py`), el generador/benchmark reproducible de rendimiento (`analytics/benchmark/`) y la ampliación de pruebas automatizadas.
- **Verificaciones realizadas:** Revisión manual del código y consultas SQL generadas, ejecución completa sobre Docker Compose de las 192 pruebas automatizadas (Etapa 1 y Etapa 2), corridas reales del DAG `medicitas_olap` desde PostgreSQL hasta Spark Thrift Server (Beeline) y validación de aislamiento multi-clínica y reinicio persistente en Superset.

### [José Jiménez](https://github.com/JoseJimenez01)

- **Etapa 1**: estudio de términos técnicos, explicación de uso de tecnologías, solución de errores, consulta de documentación, generar schema sql y generación de data de prueba de la base de datos.
- **Etapa 2**: reorganización de la documentación siguiendo las recomendaciones, reorganización de los módulos de la fase 2 ya que se estaba subiendo todo en partes diferentes, se comprobó parcialmente que la generación de código fuese algo que realmente es algo que se implemente de esa forma,
verificación de que no existan inconsistencias en el proyecto, verificación de información basura que pueda entorpecer su verdadero funcionamiento.