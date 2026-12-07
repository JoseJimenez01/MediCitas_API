# Comandos de ejecución y pruebas — MediCitas

Este documento concentra todos los comandos de arranque, verificación, pruebas, persistencia y apagado utilizados en el proyecto. Los requisitos previos y la descripción del sistema están en el [`README.md`](../README.md).

---

## 1. Puesta en marcha (reproducible)

**Previo (una sola vez):**

```bash
cp .env.example .env     # y ajustar valores si se desea (los de ejemplo funcionan)
```

**Arrancar el sistema completo:**

```bash
docker compose up -d --build
```

Este único comando:

1. crea la red, los **volúmenes** (`postgres_data`, `olap_data`, `olap_publication`, `superset_home`, `airflow_home`) y los servicios (`bd`, `redis`, `auth`, `api`, Spark, Hive Metastore, Superset y Airflow); `olap-extractor` y `warehouse` requieren el perfil `olap`;
2. inicia **PostgreSQL** y **Redis** y espera a que estén sanos;
3. inicializa la base `keycloakdb` (script `db/init`) e inicia **Keycloak**, que importa
   el realm versionado `keycloak/realm-export.json` (`--import-realm`);
4. cuando sus dependencias están sanas, inicia la **API**, que carga `001-schema.sql` y `002-seed.sql`
   si la base está vacía y arranca escuchando en `:8080`.

---

## 2. Verificación y ciclo con token

### 2.1 Estado de los servicios y healthchecks

**Verificar que el sistema quedó arriba y sano:**

```bash
docker compose ps          # todos los servicios en estado "healthy"
curl -s http://localhost:8080/health   # {"status":"healthy"} -> 200
curl -s http://localhost:8080/ready    # {"status":"ready"}   -> 200
```
> `/health` responde **sin tocar la base** (liveness). `/ready` comprueba la conexión a
> PostgreSQL y Redis (readiness): `200` si responden, `503` si no.

### 2.2 Ciclo con y sin token

**Probar un ciclo con y sin token** validando la firma contra Keycloak:

```bash
# 1. Sin token -> 401
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8080/api/pacientes

# 2. Obtener token del usuario "recepcion1" (Clínica 1, contraseña por defecto MediCitas123!)
TOKEN=$(curl -s -X POST http://localhost:8081/realms/medicitas/protocol/openid-connect/token \
  -d "grant_type=password" -d "client_id=medicitas-api" \
  -d "username=recepcion1" -d "password=MediCitas123!" \
  | python3 -c "import sys,json;print(json.load(sys.stdin)['access_token'])")

# 3. Consultar identidad y pacientes de la clínica -> 200
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/yo
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/pacientes

# 4. Consultar disponibilidad (RF7, caché en Redis) -> 200
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8080/api/disponibilidad?profesionalId=1&servicioId=1&fecha=2026-11-23"

# 5. Operación no permitida para recepción (consultar auditoría RF19) -> 403
curl -s -o /dev/null -w "%{http_code}\n" \
  -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/auditoria
```

También se incluye el script reproducible [`scripts/demo-ciclo-cita.sh`](../scripts/demo-ciclo-cita.sh) y la colección de peticiones [`docs/medicitas.http`](medicitas.http) para demostrar de punta a punta el ciclo de una cita (`RF7`–`RF11`, `RF17`, `RF19`, `I5`, `I8`).

---

## 3. Pruebas (unitarias + integración — **192 pruebas totales**)

### Ejecución unificada (Etapa 1 + Etapa 2)

Con `.env` preparado, correr **todas las 192 pruebas** (`33` Etapa 1 C# + `159` Etapa 2 OLAP) con un solo comando:

```bash
./scripts/test.sh
# En Windows PowerShell:
powershell -File scripts/test.ps1
```

### Imágenes autocontenidas (`--network host`, con el stack ya levantado)

```bash
# Etapa 1: 33 pruebas C# xUnit (unitarias + integración)
docker build --target tests -t medicitas-tests . && docker run --rm --network host medicitas-tests

# Etapa 2: 159 pruebas OLAP unificadas en un solo pytest (extracción, Spark, DAG, SCD2, control, benchmark y CA7 Superset)
docker build -f analytics/images/airflow/Dockerfile --target olap-tests -t medicitas-olap-tests . \
  && docker run --rm --network host medicitas-olap-tests
```

O vía Docker Compose:

```bash
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests
docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm olap-tests
```

Con el SDK de .NET 8 instalado localmente (solo Etapa 1):

```bash
dotnet test Project_MediCitas_API.Tests/Project_MediCitas_API.Tests.csproj
```

**Solo unitarias de Etapa 1** (sin requerir contenedores activos):

```bash
docker run --rm --network host medicitas-tests --filter "FullyQualifiedName~Unit"
```

### Operación del pipeline OLAP y benchmark

```bash
# Recorrido operativo completo E2E (modifica el OLTP de prueba)
./scripts/olap-e2e.sh

# DAG manual: carga automática o reproceso de un lote/periodo
docker compose exec -T airflow airflow dags test medicitas_olap
docker compose exec -T airflow airflow dags test medicitas_olap 2026-12-05T00:00:00 \
  --conf '{"batch_id":"historico-01","periodo_desde":"2026-01-01","periodo_hasta":"2027-01-01"}'

# Benchmark reproducible E2-12 (600 000 citas, semilla 20261205, 5 corridas alternadas)
docker compose exec -T airflow python -m benchmark.run_benchmark \
  --rows 600000 --seed 20261205 --clinics 4 --months 12 --runs 5 --warmup 2 \
  --output-json /opt/medicitas/benchmark/results_e2_12.json \
  --output-md /opt/medicitas/benchmark/RENDIMIENTO_OLAP.md

# Rechazos y métricas
docker compose exec -T airflow ls -R /opt/warehouse/rejects
tail -n 5 analytics/metrics/dag_runs.jsonl

# Persistencia tras reinicio (CA1 / E2-11)
./scripts/verify-persistence.sh
```

La matriz completa requisito–prueba–evidencia está en [`docs/INFORME_PRUEBAS.md`](INFORME_PRUEBAS.md) y [`docs/PRUEBAS.md`](PRUEBAS.md).

---

## 4. Verificar la persistencia tras un reinicio

Los datos viven en el **volumen** `postgres_data`, no en la app:

```bash
# 1. Bajar el sistema SIN borrar volúmenes
docker compose down

# 2. Volver a levantar
docker compose up -d

# 3. Verificar que las clínicas y pacientes siguen presentes
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/pacientes
```

> Usar `docker compose down` **sin** la bandera `-v`. Con `-v` se borra el volumen y los
> datos se pierden (útil para volver a un estado limpio, no para esta comprobación).

---

## 5. Apagar el sistema

```bash
docker compose down             # detiene y borra los contenedores, conserva el volumen
docker compose down -v          # idem, pero BORRA el volumen (pierde los datos)
docker compose down --rmi local # además elimina las imágenes locales construidas
```
