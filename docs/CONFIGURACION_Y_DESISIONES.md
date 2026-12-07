# Configuración, autenticación y decisiones de contenerización y orquestación

Este documento reúne la configuración por variables de entorno, la autenticación delegada en Keycloak, la inicialización automática del esquema y las decisiones técnicas de contenerización (`Dockerfile`) y orquestación (`docker-compose.yml`).

---

## 1. Configuración (variables de entorno)

La imagen y el código **no contienen secretos**. Todo se inyecta por entorno usando
`.env.example` como plantilla; el `.env` real está en `.gitignore` y nunca se versiona.

| Variable | Descripción | Ejemplo |
|---|---|---|
| `API_PORT` / `KC_PORT` / `PG_PORT` | Puertos publicados al host de la API, Keycloak y PostgreSQL | `8080` / `8081` / `5432` |
| `TAG_PG` / `TAG_KC` | Tags de las imágenes `postgres` y `keycloak` | `16-alpine` / `26.0.8` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | Credenciales de bootstrap y base de datos | `postgres` / `secretodesk` / `medicitasdb` |
| `APP_DB_USER` / `APP_DB_PASSWORD` | Usuario de aplicación sin privilegios de superusuario | `medicitas_app` / `medicitas-local-pass` |
| `OLAP_DB_USER` / `OLAP_DB_PASSWORD` | Cuenta OLAP de mínimo privilegio (solo 4 vistas sin PII) | `medicitas_olap` / `medicitas-olap-local-pass` |
| `REDIS_CONNECTION` | Endpoint de Redis en la red de Compose | `redis:6379` |
| `KC_BOOTSTRAP_ADMIN_USERNAME` / `KC_BOOTSTRAP_ADMIN_PASSWORD` | Admin del realm `master` | `admin` / `admin` |
| `KEYCLOAK_AUTHORITY` / `KEYCLOAK_VALID_ISSUER` | Emisor OIDC por nombre de servicio | `http://auth:8080/realms/medicitas` |
| `MED_TEST_PASSWORD` | Contraseña de los usuarios de prueba en Keycloak | `MediCitas123!` |
| `MED_ADMIN_CLIENT_SECRET` | Secret del cliente de aprovisionamiento en Keycloak | `medicitas-provisioning-local` |
| `TAG_SPARK` / `TAG_HIVE` / `TAG_SUPERSET` / `TAG_AIRFLOW` | Versiones compatibles del stack analítico | `3.5.10` / `3.1.3` / `4.1.1` / `3.4.0` |
| `SUPERSET_SECRET_KEY` / `SUPERSET_ADMIN_PASSWORD` / `SUPERSET_PORT` | Firma de sesiones, admin de Superset y puerto HTTP | — / `admin` / `8088` |
| `SUPERSET_CLINIC_PASSWORD` / `SUPERSET_CLINIC_IDS` | Contraseña e IDs de las cuentas restringidas por clínica (`clinica1`..`clinica6`) | `MediCitasOlap123!` / `1,2,3,4,5,6` |
| `SUPERSET_BOOTSTRAP_RETRIES` / `SUPERSET_BOOTSTRAP_RETRY_DELAY_SECONDS` | Reintentos del bootstrap en segundo plano mientras el esquema `medicitas_olap` aún no existe (`0` = sin límite) | `0` / `5` |
| `SPARK_MASTER_UI_PORT` / `SPARK_THRIFT_PORT` | UI de Spark y puerto HiveServer2 del Thrift Server | `8082` / `10000` |
| `AIRFLOW_PORT` / `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | UI de Airflow y credenciales del admin (SimpleAuthManager) | `8085` / `admin` / `admin` |
| `MEDICITAS_CONTROL` | Directorio compartido para locks (`pipeline.lock`, `queries.lock`) y `publishing.json` | `/opt/medicitas/control` |

---

## 2. Autenticación con Keycloak

- El servicio **no** implementa login ni firma de tokens; solo **valida** los JWT que
  recibe contra el proveedor (`AddJwtBearer` + `options.Authority`).
- El realm `medicitas` está versionado en `keycloak/realm-export.json` y se importa al
  arrancar Keycloak (`start-dev --import-realm`). Contiene los roles `platform-admin`, `clinic-admin`, `reception` y `professional`, junto con los usuarios de prueba (`plataforma`, `admin1..3`, `recepcion1..3`, `profesional1..3`, `profesional1b..3b`).
- El rol llega en `realm_access.roles`; `Auth/KeycloakClaimsTransformation.cs` lo
  extrae y lo expone como `ClaimTypes.Role`.
- A partir del claim `sub`, la API resuelve el usuario y su `id_clinica` en PostgreSQL (`SP_ResolverIdentidad`). Sin token o token inválido → **401**; rol inadecuado o clínica ajena → **403**.

---

## 3. Inicialización automática del esquema

Al arrancar, `scripts/api-entrypoint.sh` ejecuta `dotnet Project_MediCitas_API.dll --initialize-only` con reintentos contra la base: si las tablas del dominio no existen, ejecuta `001-schema.sql` y `002-seed.sql`; además aplica de forma idempotente `003-olap-extraction.sql` (versionamiento `cita.version`, `cambio_seq`, vistas sin PII y rol `app_olap_extractor`), configura los usuarios `medicitas_app` y `medicitas_olap` y luego limpia las variables de bootstrap antes de iniciar el servidor web. **No hay que cargar esquemas a mano.**

---

## 4. Decisiones de contenerización (`Dockerfile`)

| Decisión | Justificación |
|---|---|
| `FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build` | Imagen **base oficial** de Microsoft para .NET 8 para compilar y publicar el servicio. |
| Etapa `FROM build AS tests` | Permite ejecutar `dotnet test` dentro de Docker sin depender del SDK instalado en el host. |
| Etapa de ejecución `FROM mcr.microsoft.com/dotnet/aspnet:8.0` | **Multi-stage**: la imagen final lleva solo el runtime ASP.NET, sin SDK ni herramientas de compilación. |
| `.dockerignore` | Excluye `.git`, `bin/`, `obj/`, `.env*` y documentación para reducir el contexto de compilación. |
| `ENTRYPOINT ["/app/api-entrypoint.sh"]` | Inicializa la base de datos de forma idempotente y arranca el proceso en `:8080`. |

---

## 5. Decisiones de orquestación (`docker-compose.yml`)

| Decisión | Justificación |
|---|---|
| Red por **nombre de servicio** (`bd`, `redis`, `auth`) | La app alcanza la base, la caché y el proveedor por nombre de servicio en la red de Compose. |
| Volumen `postgres_data` | Los datos de PostgreSQL residen en un volumen declarado que sobrevive a `down`/`up`. |
| `healthcheck` en los cuatro servicios | `bd` usa `pg_isready`; `redis` usa `redis-cli ping`; `auth` consulta `/health/ready`; `api` consulta `/health`. |
| `depends_on: condition: service_healthy` | La API espera a que PostgreSQL, Redis y Keycloak estén sanos antes de iniciar. |
| `--import-realm` + `keycloak/realm-export.json` | El realm se importa solo al arrancar con cero pasos manuales en la consola de Keycloak. |

### 5.1 Stack analítico (Spark 3.5.10 + Hive Metastore 3.1.3 + Superset 4.1.1 + Airflow 3.4.0)

El catálogo Hive usa Derby embebido en `analytics/metastore/`; Superset y Airflow guardan
sus metadatos en SQLite dentro de volúmenes propios. **No hay contenedor PostgreSQL
analítico**. Los datos crudos y las tablas Parquet viven en `olap_data`, montado en
`/opt/medicitas/olap` y compartido por `olap-extractor`, Airflow, Spark y el metastore.
Superset solo consume Spark SQL por el Thrift Server (HiveServer2); el motor es Spark.

| Servicio | Uso |
|---|---|
| `hive-metastore` | Catálogo Hive embebido (Derby), sin motor Hive propio |
| `spark-master` / `spark-worker` | Clúster Spark standalone, UI en `SPARK_MASTER_UI_PORT` |
| `spark-thrift-server` | Endpoint HiveServer2 en `SPARK_THRIFT_PORT`, mismo catálogo y volumen que los jobs |
| `superset` | UI en `SUPERSET_PORT`; lleva el driver `pyhive` instalado en la imagen |
| `airflow` | `airflow standalone` en `AIRFLOW_PORT`; DAGs con PySpark 3.5.10 sobre `olap_data` |
| `olap-extractor` / `warehouse` | Perfil `olap`; extracción y publicación por CLI/backfill sobre `olap_publication` |

La API no declara dependencia de ningún servicio analítico: si Spark, Superset o
Airflow caen, el servicio REST sigue arrancando. El detalle del flujo está en
[`OLAP.md`](OLAP.md).

En Superset, la conexión **Spark SQL** (`hive://hive@spark-thrift-server:10000/medicitas_olap?auth=NONE`), los datasets `v_citas` y `v_ultima_carga`, el dashboard `medicitas-olap`, los roles mínimos `Clinica_1`..`Clinica_6` y las reglas RLS `id_clinica = <id>` se aprovisionan **automáticamente** al arrancar mediante `analytics/images/superset/entrypoint.sh` y `analytics/superset/bootstrap_superset.py` (sin pasos manuales).

Las versiones son compatibles: Spark 3.5 usa el cliente Hive 2.3.9 y Hive Metastore 3.1.3 conserva los
métodos Thrift antiguos (Hive 4.x los eliminó y rompería esta combinación).
