# Servicio OLTP — diseño, contrato HTTP y evidencia

Documento canónico de la **Etapa 1** de MediCitas: contrato de rutas, colección de peticiones reproducible y diseño de la base de datos (normalización, multi-tenancy, RLS, concurrencia, caché e índices). Recoge el detalle que antes estaba disperso entre el diseño de la base de datos y el README raíz.

## Índice

1. [Propósito y alcance](#1-propósito-y-alcance)
2. [Arquitectura y arranque](#2-arquitectura-y-arranque)
3. [Contrato de rutas HTTP](#3-contrato-de-rutas-http)
4. [Colección de peticiones reproducible](#4-colección-de-peticiones-reproducible)
5. [Diseño de la base de datos](#5-diseño-de-la-base-de-datos)
6. [Inicialización del esquema](#6-inicialización-del-esquema)
7. [Pruebas](#7-pruebas)
8. [Referencias](#8-referencias)

---

## 1. Propósito y alcance

Incluye el servicio transaccional:API REST en ASP.NET Core 8,PostgreSQL con RLS, Redis y Keycloak, su contrato HTTP, la demostración reproducible del ciclo de una cita y el diseño del esquema con sus mediciones.

**No incluido:** el pipeline analítico y la Etapa 2 (en [`docs/OLAP.md`](OLAP.md)); las matrices de pruebas y criterios (en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md)); los comandos generales de arranque, verificación y persistencia (en [`docs/COMANDOS.md`](COMANDOS.md)); y la configuración por entorno, autenticación y decisiones de contenerización (en [`docs/CONFIGURACION_Y_DESISIONES.md`](CONFIGURACION_Y_DESISIONES.md)).

---

## 2. Arquitectura y arranque

```text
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

**Puertos publicados al host:** API en `http://localhost:8080`, Keycloak en `http://localhost:8081` y PostgreSQL en `localhost:5432`. Versiones de referencia: PostgreSQL `16-alpine`, Redis `7.4-alpine`, Keycloak `26.0.8` y .NET `8.0`.

`docker compose up -d --build` crea la red, los volúmenes (`postgres_data` y los volúmenes analíticos) y los servicios; espera a que PostgreSQL y Redis estén sanos, importa el realm `keycloak/realm-export.json` y arranca la API en `:8080`. Los datos de PostgreSQL residen en `postgres_data`, que sobrevive a `docker compose down` sin `-v`. Los comandos completos están en [`docs/COMANDOS.md`](COMANDOS.md).

Los healthchecks son `GET /health` (liveness, sin tocar la base) y `GET /ready` (readiness: PostgreSQL y Redis, `503` si fallan).

---

## 3. Contrato de rutas HTTP

### 3.1 Salud y disponibilidad

| Método | Ruta | Descripción | Respuesta |
|---|---|---|---|
| `GET` | `/health` | **Liveness**. No toca la base de datos. | `200` `{"status":"healthy"}` |
| `GET` | `/ready` | **Readiness**. Verifica la conexión a PostgreSQL y Redis. | `200` `{"status":"ready"}` o `503` |

### 3.2 Rutas del dominio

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

### 3.3 Desenlaces de la reserva

| Resultado | Comportamiento |
|---|---|
| **Concedida (`201 Created`)** | Se crea la cita en estado `reservada`, se calcula `horaFin` según `servicio.duracion_min` y se invalida la caché del profesional en Redis. |
| **Espacio ya tomado (`409 Conflict`)** | Las restricciones GiST (`I1` profesional o `I2` paciente) detectan un solape concurrente o previo (`SQLSTATE 23P01`). |
| **Solicitud inválida (`400 Bad Request`)** | Datos faltantes, fecha en el pasado, profesional no habilitado para el servicio (`RF4`), horario fuera de jornada o dentro de un bloqueo (`I3`). |

### 3.4 Autenticación y permisos

El servicio **no** implementa login ni firma de tokens: solo valida los JWT contra Keycloak (`AddJwtBearer` + `options.Authority`). El realm `medicitas` está versionado en `keycloak/realm-export.json` y se importa al arrancar; define los roles `platform-admin`, `clinic-admin`, `reception` y `professional` y los usuarios de prueba (`plataforma`, `admin1..3`, `recepcion1..3`, `profesional1..3`, `profesional1b..3b`).

El rol llega en `realm_access.roles` y `Auth/KeycloakClaimsTransformation.cs` lo expone como `ClaimTypes.Role`. A partir del claim `sub`, `SP_ResolverIdentidad` resuelve el usuario y su `id_clinica`. Sin token o token inválido → **401**; rol inadecuado o clínica ajena → **403**. La configuración detallada está en [`docs/CONFIGURACION_Y_DESISIONES.md`](CONFIGURACION_Y_DESISIONES.md#2-autenticación-con-keycloak).

---

## 4. Colección de peticiones reproducible

La colección ejecutable está en [`docs/medicitas.http`](medicitas.http) (compatible con VS Code REST Client y JetBrains). Define tres variables —`@api = http://localhost:8080`, `@kc = http://localhost:8081/realms/medicitas/protocol/openid-connect/token` y `@password = MediCitas123!`— y cuatro tokens (`plataforma`, `admin1`, `recepcion1` y `profesional1`) que se reutilizan en los flujos.

| Bloque | Qué demuestra | Peticiones principales |
|---|---|---|
| 0. Salud | Liveness y readiness sin token | `GET /health`, `GET /ready` |
| 1. Tokens | Obtención de JWT por rol | `POST {{kc}}` con `grant_type=password` |
| 2. Identidad | Resolución de identidad y tenant (`RF17`, `I5`) | `GET /api/yo` |
| 3. Administración | Alta de clínica desde `platform-admin` (`RF1`) y catálogos (`RF2`–`RF4`) | `POST /api/clinicas`, `GET /api/usuarios`, `GET /api/servicios`, `GET /api/profesionales` |
| 4. Horarios y bloqueos | Configuración semanal y excepciones (`RF5`, `RF6`) | `GET /api/profesionales/1/horarios`, `POST /api/profesionales/1/bloqueos` |
| 5. Disponibilidad | Caché Redis y búsqueda por servicio (`RF7`, `RF8`) | `GET /api/disponibilidad`, `GET /api/disponibilidad/servicios/1` |
| 6. Ciclo de la cita | Reservar, reprogramar y cancelar (`RF9`–`RF11`) | `POST /api/citas`, `POST /api/citas/{id}/reprogramar`, `POST /api/citas/{id}/cancelar` |
| 7. Desenlace y nota | Registro de atención y nota clínica (`RF12`, `RF15`) | `POST /api/citas/1/desenlace`, `POST/GET /api/citas/1/nota` |
| 8. Consultas | Pacientes, historial, agenda, estadísticas y auditoría (`RF14`, `RF16`, `RF19`, `RF20`) | `GET /api/pacientes`, `GET /api/pacientes/1/historial`, `GET /api/agenda`, `GET /api/estadisticas/citas`, `GET /api/auditoria` |
| 9. Pruebas negativas | Sin token (`401`), rol inadecuado (`403`) y fuga entre clínicas (`I5`) | `GET /api/pacientes`, `GET /api/auditoria`, `GET /api/pacientes?clinicaId=2` |

El script [`scripts/demo-ciclo-cita.sh`](../scripts/demo-ciclo-cita.sh) ejecuta el mismo recorrido de punta a punta con `curl`.

---

## 5. Diseño de la base de datos

### 5.1 Diagrama entidad-relación y normalización

![Diagrama de la base de datos](imgs/database_diagram.png)

**Justificación de 3FN y desnormalización controlada:**

1. **1FN (Atributos atómicos):** todas las columnas guardan valores escalares simples. Los servicios que brinda cada profesional se separan en `profesional_x_servicio` y las franjas horarias en filas de `horario_atencion`.
2. **2FN (Dependencia completa de la clave):** en las tablas con PK compuesta `(id_clinica, id)` o `(id_clinica, id_profesional, id_servicio)`, ningún atributo no clave depende solo de una parte de la clave; los datos del servicio viven en `servicio` y los del profesional en `profesional`.
3. **3FN (Sin dependencias transitivas):** los catálogos `rol` y `especialidad` están separados; las notas clínicas están en `nota_clinica` (solo para citas atendidas) y la duración se define en `servicio.duracion_min` (`hora_fin` en `cita` se calcula por trigger al insertar para indexar el rango con `tstzrange`).
4. **Desnormalización deliberada (`id_clinica`):** se repite `id_clinica` en las tablas hijas para formar PK y FK compuestas `(id_clinica, id)`. Esto impide en el motor referenciar registros de otra clínica (`I5`), permite indexar con prefijo `id_clinica` y evita subconsultas en las políticas de RLS.

### 5.2 Diccionario de datos

**Tipos `ENUM`:**

- `motivo_bloqueo`: `'vacaciones'`, `'permisos'`, `'capacitaciones'`, `'cierre_clinica'`.
- `estado_cita`: `'reservada'`, `'reprogramada'`, `'cancelada'`, `'atendida'`, `'ausente'`.
- `accion_auditoria`: `'lectura'`, `'escritura'`.

| Tabla | Clave Primaria | Claves Foráneas y Restricciones Principales | Propósito |
|---|---|---|---|
| `clinica` | `(id)` | `UNIQUE (cedula_juridica)`, trigger valida `zona_horaria` | Tenant (clínica médica, `RF1`). |
| `rol` | `(id)` | `UNIQUE (nombre)` | Roles: plataforma (`1`), admin (`2`), recepción (`3`), profesional (`4`). |
| `especialidad` | `(id)` | `UNIQUE (nombre)` | Catálogo de especialidades médicas (`RF3`, `RF4`). |
| `usuario` | `(id)` | `FK -> clinica`, `FK -> rol`, `UNIQUE (token_sub)`, `UNIQUE (id_clinica, id)` | Usuarios vinculados al `sub` de Keycloak (`RF2`, `RF17`). |
| `servicio` | `(id_clinica, id)` | `FK -> clinica`, `FK -> especialidad`, `CHECK (duracion_min BETWEEN 1 AND 480)` | Servicios médicos y su duración (`RF3`, `I4`). |
| `profesional` | `(id_clinica, id)` | `FK (id_clinica, id_usuario) -> usuario`, `FK -> especialidad` | Profesionales de salud activos en la clínica (`RF4`). |
| `profesional_x_servicio` | `(id_clinica, id_profesional, id_servicio)` | `FK -> profesional`, `FK -> servicio` | Servicios habilitados por profesional (`RF4`). |
| `horario_atencion` | `(id_clinica, id)` | `FK -> profesional`, `CHECK (dia BETWEEN 1 AND 7)`, `EXCLUDE USING gist (ex_horario_sin_solape)` | Bloques semanales de atención (`RF5`, `I3`). |
| `bloqueo_agenda` | `(id_clinica, id)` | `FK -> profesional`, `FK -> usuario`, `CHECK (hora_fin > hora_inicio)` | Excepciones/bloqueos de agenda (`RF6`, `I3`). |
| `paciente` | `(id_clinica, id)` | `FK -> clinica`, `UNIQUE (id_clinica, identificacion)` | Pacientes y datos de contacto auditados (`RF14`, `RF18`). |
| `cita` | `(id_clinica, id)` | `FK -> paciente, profesional, servicio`, `EXCLUDE USING gist` para profesional (`I1`) y paciente (`I2`) | Citas médicas y su ciclo de estados (`RF9`–`RF13`). |
| `nota_clinica` | `(id_clinica, id)` | `FK -> cita`, `FK -> profesional`, `UNIQUE (id_clinica, id_cita)` | Nota clínica de una cita atendida (`RF15`, `RF18`). |
| `registro_auditoria` | `(id_clinica, id)` | `FK -> usuario, paciente, nota_clinica`, triggers `append-only` (`I6`) | Bitácora inmutable de accesos a contacto y notas (`RF18`, `RF19`). |
| `db_error` | `(error_id)` | — | Registro de errores capturados en los procedimientos `SP_*`. |

### 5.3 Multi-tenancy y Row-Level Security

Cada clínica es un tenant y sus datos no deben ser accesibles desde otra. Se consideraron tres estrategias:

| Criterio | Esquema por tenant | Columna discriminadora (`id_clinica`) | Columna discriminadora + RLS (Módulo adicional) |
|---|---|---|---|
| Mantenimiento y migraciones | Complejo: replicar DDL en cada esquema | Simple: un solo esquema `public` | Simple: un solo esquema `public` |
| Escalabilidad en catálogo | Crece con el número de clínicas | Constante (14 tablas) | Constante (14 tablas) |
| Seguridad ante olvido de `WHERE` | Aislado por `search_path` | Depende de incluir `WHERE id_clinica = ...` | **Filtrado forzoso en el motor** (`FORCE ROW LEVEL SECURITY`) |

Se eligió la **columna discriminadora**: el esquema por tenant se vuelve difícil de mantener al crecer el número de clínicas. `clinica.id` es el tenant; toda tabla propia de una clínica lleva `id_clinica NOT NULL` y PK compuesta `(id_clinica, id)`. Las FK entre tablas del tenant también son compuestas, así la base impide referenciar datos de otra clínica. Son globales, sin `id_clinica`: `clinica`, `rol` y `especialidad`; `usuario` tiene PK simple porque el administrador de plataforma no pertenece a ninguna clínica.

**Módulo adicional (RLS):** el backend fija el tenant y el rol al inicio de cada transacción con `SET LOCAL ROLE <rol>; SELECT set_config('app.id_clinica', '<id>', TRUE);`, tomados del token validado. Todas las tablas con `id_clinica` (más `usuario` y `clinica`) tienen RLS activado y forzado, con una política que exige `id_clinica = app_id_clinica()` al leer y escribir. Sin contexto no se ve ni se escribe ninguna fila.

**Comparación experimental: sin RLS vs. con RLS** (sobre 55.943 citas; consulta de citas de un profesional en una semana, `id_clinica = 1`, `id_profesional = 1`):

- **Sin RLS (solo columna discriminadora):**

  ```text
  Bitmap Heap Scan on cita c  (cost=17.44..628.46 rows=7 width=28) (actual time=0.148..0.379 rows=33 loops=1)
    Recheck Cond: ((id_clinica = 1) AND (hora_inicio >= '2026-10-01 06:00:00+00') AND (hora_inicio < '2026-10-08 06:00:00+00'))
    Filter: (id_profesional = 1)
    Buffers: shared hit=100
    ->  Bitmap Index Scan on ix_cita_agenda_clinica  (cost=0.00..17.44 rows=412 width=0) (actual time=0.042..0.043 rows=420 loops=1)
  Planning Time: 0.049 ms | Execution Time: 0.394 ms
  ```

- **Con RLS activo** (`SET LOCAL ROLE app_recepcion; SELECT set_config('app.id_clinica', '1', true)`):

  ```text
  Result  (cost=17.46..628.48 rows=7 width=28) (actual time=0.051..0.088 rows=33 loops=1)
    One-Time Filter: ($0 = 1)
    Buffers: shared hit=100
    InitPlan 1 (returns $0)
      ->  Result  (cost=0.00..0.02 rows=1 width=4) (actual time=0.001..0.001 rows=1 loops=1)
    ->  Bitmap Heap Scan on cita c  (cost=17.46..628.48 rows=7 width=28) (actual time=0.049..0.084 rows=33 loops=1)
          ->  Bitmap Index Scan on ix_cita_agenda_clinica  (cost=0.00..17.44 rows=412 width=0) (actual time=0.019..0.019 rows=420 loops=1)
  Planning Time: 0.061 ms | Execution Time: 0.111 ms
  ```

Como `app_id_clinica()` es `STABLE`, PostgreSQL la evalúa una sola vez (`InitPlan 1`) y usa el mismo índice `ix_cita_agenda_clinica`, leyendo los mismos 100 buffers: la medición con RLS fue de **0.111 ms** frente a **0.394 ms** sin él, sin sobrecosto apreciable.

**Trade-off:** frente al esquema por tenant, la columna discriminadora mantiene un único esquema `public` (migraciones simples y catálogo constante), pero deja el aislamiento en manos de que cada consulta incluya `WHERE id_clinica = ...`. El RLS elimina ese riesgo forzando el filtrado en el motor, a cambio de la desnormalización deliberada de repetir `id_clinica` (rompe la 3FN, pero permite PK/FK compuestas e indexar por tenant) y de la obligación de fijar el contexto en cada transacción.

### 5.4 Transacciones, aislamiento y pregunta rectora

- **Nivel de aislamiento elegido:** `READ COMMITTED` junto con las restricciones GiST `ex_cita_profesional_sin_solape` (`I1`) y `ex_cita_paciente_sin_solape` (`I2`).
  - `REPEATABLE READ` no evita por sí solo que dos transacciones inserten filas nuevas en el mismo horario si no existe una restricción de índice.
  - `SERIALIZABLE` introduce bloqueos de predicado (`SIREAD`) que pueden abortar reservas concurrentes de horarios distintos del mismo profesional.
  - Con `READ COMMITTED` + `EXCLUDE USING gist`, solo se bloquean entre sí las reservas cuyos rangos `[hora_inicio, hora_fin)` realmente se solapan.

**Pregunta rectora — ¿En qué punto exacto se serializan dos reservas que compiten por el mismo espacio y por qué basta?**

- Se serializan al ejecutar `INSERT INTO cita` dentro de `SP_ReservarCita` / `SP_ReprogramarCita`, cuando PostgreSQL verifica el índice GiST de las restricciones `EXCLUDE`.
- Cuando dos transacciones concurrentes insertan rangos que se solapan (`&&`), la segunda encuentra en el índice GiST la entrada aún no confirmada de la primera y espera sobre su `XID` (`XactLockTableWait`).
- Al confirmar la primera, la segunda despierta y falla con `SQLSTATE 23P01` (`exclusion_violation`), que el procedimiento captura, registra en `db_error` y devuelve como `OutResult = 409` (`HTTP 409 Conflict`).

### 5.5 Roles de menor privilegio y auditoría append-only

La aplicación conecta con `medicitas_app` (`NOBYPASSRLS`, `NOSUPERUSER`) y en cada transacción asume con `SET LOCAL ROLE`:

- `app_plataforma`: solo `INSERT/SELECT` en `clinica` y `usuario` (`RF1`).
- `app_admin_clinica`: catálogos, horarios, bloqueos, pacientes, citas y lectura de `registro_auditoria` (`RF19`), sin escritura en `nota_clinica`.
- `app_recepcion`: lectura de catálogos/agenda y gestión de `paciente` y `cita`, sin acceso a `nota_clinica` ni `registro_auditoria`.
- `app_profesional`: consulta de su agenda/pacientes, desenlace de sus citas (`RF12`) y creación/lectura de `nota_clinica` (`RF15`).

**Bitácora inmutable (`I6`):** `registro_auditoria` tiene `REVOKE UPDATE, DELETE, TRUNCATE`, solo políticas RLS para `INSERT` y `SELECT`, y los triggers `trg_auditoria_no_update_delete` / `trg_auditoria_no_truncate` rechazan cualquier modificación o borrado con `SQLSTATE 42501`.

### 5.6 Caché de disponibilidad en Redis

- **Clave y estructura:** Hash por clínica y profesional `med:disp:{idClinica}:{idProfesional}`, campo `{idServicio}:{fecha:yyyy-MM-dd}` y TTL de respaldo de 5 minutos.
- **Política de invalidación (`I8`):** tras confirmar (`COMMIT`) cualquier reserva, reprogramación, cancelación, desenlace o cambio de horario/bloqueo/servicio, la API ejecuta `DEL med:disp:{idClinica}:{idProfesional}`, invalidando de inmediato todas las fechas cacheadas de ese profesional.
- **Fuente de verdad (`I7`):** `SP_ReservarCita` y `SP_ReprogramarCita` validan siempre en PostgreSQL, nunca desde Redis.

Medición de `GET /api/disponibilidad`:

| Escenario | Corrida 1 | Corrida 2 | Corrida 3 | Promedio |
|---|---|---|---|---|
| **Sin caché (`cacheHit: false`, PostgreSQL)** | `9.87 ms` | `10.96 ms` | `10.26 ms` | **`10.36 ms`** |
| **Con caché (`cacheHit: true`, Redis)** | `1.98 ms` | `2.57 ms` | `2.02 ms` | **`2.19 ms`** |

### 5.7 Índices y planes de ejecución

**Índices principales del esquema:**

- `ex_horario_sin_solape` (GiST en `horario_atencion`): evita solapes (`RF5`) y filtra por `(id_clinica, id_profesional, dia)` en `RF7`/`RF8`.
- `ex_cita_profesional_sin_solape` y `ex_cita_paciente_sin_solape` (GiST parciales en `cita`): garantizan `I1` e `I2`.
- `ix_cita_agenda_clinica` (`(id_clinica, hora_inicio, id_profesional)`): agenda del día (`RF16`) y conteo por estado (`RF20`).
- `ix_cita_profesional_inicio` (`(id_clinica, id_profesional, hora_inicio) WHERE estado IN ('reservada','atendida')`): disponibilidad (`RF7`, `RF8`) y conflictos de bloqueo (`RF6`).
- `ix_cita_paciente_historial` (`(id_clinica, id_paciente, hora_inicio DESC)`): historial de citas del paciente (`RF14`).
- `ix_auditoria_clinica_fecha`, `ix_auditoria_usuario`, `ix_auditoria_paciente`: filtros de auditoría (`RF19`).

Planes medidos con `EXPLAIN ANALYZE` sobre 55.943 citas y 70.033 registros de auditoría:

**1. Disponibilidad de un profesional (`RF7`):**

```text
Sort  (cost=1374.50..1375.32 rows=329 width=16) (actual time=13.114..13.117 rows=13 loops=1)
  ->  Nested Loop  (cost=5.65..1358.21 rows=329 width=8) (actual time=9.019..13.088 rows=13 loops=1)
        ->  Index Scan using ex_horario_sin_solape on horario_atencion h  (actual time=6.509..6.511 rows=2 loops=1)
        ->  Nested Loop Anti Join  (actual time=1.404..3.286 rows=6 loops=2)
              ->  Bitmap Heap Scan on cita c  (actual time=0.213..1.304 rows=818 loops=1)
                    ->  Bitmap Index Scan on ix_cita_profesional_inicio  (actual time=0.173..0.174 rows=823 loops=1)
Planning Time: 1.362 ms | Execution Time: 13.214 ms
```

**2. Agenda del día (`RF16`):**

```text
Sort  (cost=188.17..188.18 rows=1 width=97) (actual time=0.379..0.381 rows=6 loops=1)
  ->  Nested Loop  (cost=5.32..188.06 rows=1 width=97) (actual time=0.206..0.367 rows=6 loops=1)
        ->  Bitmap Heap Scan on cita c  (actual time=0.157..0.256 rows=6 loops=1)
              ->  Bitmap Index Scan on ix_cita_agenda_clinica  (actual time=0.047..0.047 rows=65 loops=1)
        ->  Index Scan using pk_paciente on paciente p  (actual time=0.011..0.011 rows=1 loops=6)
Planning Time: 1.238 ms | Execution Time: 0.463 ms
```

**3. Bitácora de auditoría filtrada por paciente (`RF19`):**

```text
Sort  (cost=339.81..340.10 rows=114 width=100) (actual time=4.515..4.528 rows=443 loops=1)
  ->  Nested Loop  (cost=10.93..335.86 rows=114 width=100) (actual time=0.236..4.354 rows=443 loops=1)
        ->  Index Scan using pk_paciente on paciente p  (actual time=0.048..0.049 rows=1 loops=1)
        ->  Hash Join  (actual time=0.187..4.271 rows=443 loops=1)
              ->  Bitmap Heap Scan on registro_auditoria a  (actual time=0.140..4.107 rows=443 loops=1)
                    ->  Bitmap Index Scan on ix_auditoria_paciente  (actual time=0.101..0.101 rows=443 loops=1)
Planning Time: 1.797 ms | Execution Time: 4.658 ms
```

**4. Conteo de citas por estado en un rango de fechas (`RF20`):**

```text
Sort  (cost=792.69..792.70 rows=5 width=12) (actual time=3.121..3.123 rows=5 loops=1)
  ->  HashAggregate  (cost=792.56..792.61 rows=5 width=12) (actual time=3.103..3.104 rows=5 loops=1)
        ->  Hash Right Join  (actual time=0.257..2.987 rows=1779 loops=1)
              ->  Bitmap Heap Scan on cita c  (actual time=0.233..2.707 rows=1778 loops=1)
                    ->  Bitmap Index Scan on ix_cita_agenda_clinica  (actual time=0.221..0.221 rows=1778 loops=1)
Planning Time: 0.228 ms | Execution Time: 3.182 ms
```

---

## 6. Inicialización del esquema

No hay que cargar esquemas a mano: `scripts/api-entrypoint.sh` ejecuta `dotnet Project_MediCitas_API.dll --initialize-only` con reintentos. Si las tablas del dominio no existen, aplica `001-schema.sql` y `002-seed.sql`. De forma idempotente aplica además `003-olap-extraction.sql` (columna `version`, `cambio_seq`, vistas sin PII y rol `app_olap_extractor`), configura los usuarios `medicitas_app` y `medicitas_olap` y limpia las variables de bootstrap antes de iniciar el servidor web. Los SQL son recursos embebidos del proyecto, no migraciones de EF; el detalle del contrato OLAP está en [`docs/OLAP.md`](OLAP.md#6-origen-e-ingesta-confiable-e2-1-a-e2-3).

---

## 7. Pruebas

La Etapa 1 cuenta con **33 pruebas C# xUnit** con trazabilidad a `RF1`–`RF21` e `I1`–`I8`. Las matrices completas, los comandos reproducibles y la trazabilidad de la Etapa 2 están en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md); este documento no las reproduce.

---

## 8. Referencias

- [Parte OLTP del README raíz](../README.md#2-parte-oltp)
- [Matriz de pruebas RF/I/E2/CA/R](INFORME_PRUEBAS.md)
- [Colección de peticiones ejecutable](medicitas.http)
- [Comandos generales de arranque, verificación y persistencia](COMANDOS.md)
- [Configuración, autenticación y decisiones del servicio](CONFIGURACION_Y_DESISIONES.md)
- [Documentación técnica de la Etapa 2 OLAP](OLAP.md)
- [Diagrama editable de la arquitectura](../diagramas/etapa2-arquitectura.excalidraw)
