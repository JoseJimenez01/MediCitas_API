# Stack analítico: Spark + Hive Metastore + Superset

Este documento recoge los detalles técnicos de la integración del stack analítico y, en
particular, las dos decisiones que suelen generar dudas: **por qué hay un contenedor
PostgreSQL adicional** y **por qué existen dos Dockerfiles propios**.

---

## 1. Versiones y compatibilidad

| Componente | Versión | Imagen |
|---|---|---|
| Spark (master, worker y Thrift Server) | `3.5.10` | `apache/spark:3.5.10` |
| Hive Metastore | `3.1.3` | build local sobre `apache/hive:3.1.3` |
| Superset | `4.1.1` | build local sobre `apache/superset:4.1.1` |
| PostgreSQL de metadatos | `16-alpine` | `postgres:${TAG_PG}` |

Razón de esta combinación:

- Spark 3.5.x compila su cliente Hive contra **Hive 2.3.9** y conserva las llamadas Thrift
  antiguas (`get_table`, `get_table_objects_by_name`). Hive Metastore 3.1.3 todavía las
  expone; **Hive 4.x las eliminó** (HIVE-26537) y provoca
  `TApplicationException: Invalid method name: 'get_table'`. Por eso no se usa Hive 4.
- Superset 4.1.1 soporta el dialecto `hive://` de **PyHive**, que habla el protocolo
  HiveServer2 del Spark Thrift Server. El motor de consultas sigue siendo **Spark**;
  no se incorpora HiveServer2 ni ningún motor Hive independiente.
- La API .NET 8 **no** consume Spark directamente: no se agregó ODBC/JDBC ni paquetes
  NuGet al proyecto. Solo se le añadió `depends_on: service_healthy` hacia los nuevos
  contenedores. Las versiones se eligieron para que el endpoint HiveServer2 sea
  consumible por clientes .NET/BI estándar sin drivers propietarios en la API.

Driver instalado en Superset: `pyhive==0.7.0`, `thrift==0.20.0`, `pure-sasl==0.6.2` y
`thrift-sasl==0.4.3`. Cadena de conexión:

```
hive://hive@spark-thrift-server:10000/default
```

---

## 2. Servicios del compose

| Servicio / `container_name` | Función | Puerto host |
|---|---|---|
| `analytics-db` / `analytics-postgres` | Metadatos del catálogo Hive y de Superset | `${ANALYTICS_PG_PORT:-5433}` |
| `hive-metastore` / `hive-metastore` | Catálogo Hive sobre PostgreSQL | solo interno (`9083`) |
| `spark-master` / `spark-master` | Master Spark standalone | UI `${SPARK_MASTER_UI_PORT:-8082}` |
| `spark-worker` / `spark-worker` | Worker Spark standalone | solo interno |
| `spark-thrift-server` / `spark-thrift-server` | Endpoint HiveServer2 de Spark SQL | `${SPARK_THRIFT_PORT:-10000}` |
| `superset` / `superset` | UI y metadatos de Superset | `${SUPERSET_PORT:-8088}` |

Datos y metadatos están separados deliberadamente:

- **Warehouse (datos)**: `analytics/warehouse/`, bind mount compartido por el metastore,
  master, worker y Thrift Server en `/opt/warehouse`. `spark.sql.warehouse.dir` y
  `hive.metastore.warehouse.dir` apuntan a esa misma ruta.
- **Catálogo**: tablas `TBLS`, `DBS`, `PARTITIONS`, etc. en la base `hive_metastore` de
  `analytics-postgres`.
- **Metadatos de Superset**: base `superset` en el mismo `analytics-postgres`.

Todos los valores sensibles y las versiones viven en `.env` / `.env.example`:
`TAG_SPARK`, `TAG_HIVE`, `TAG_SUPERSET`, `ANALYTICS_PG_USER`, `ANALYTICS_PG_PASSWORD`,
`HIVE_METASTORE_DB`, `SUPERSET_DB*`, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`,
`ANALYTICS_PG_PORT`, `SPARK_MASTER_UI_PORT`, `SPARK_THRIFT_PORT` y `SUPERSET_PORT`.
El compose solo referencia `${VAR}`; no contiene passwords ni tags hardcodeados.

La API depende de los seis servicios con `condition: service_healthy`, igual que ya
dependía de `bd`, `auth` y `redis`.

---

## 3. ¿Por qué un segundo contenedor de PostgreSQL?

`bd` es la base **OLTP** del servicio médico: tiene RLS por `id_clinica`, el role
`medicitas_app`, los procedimientos `SP_*`, los scripts de `db/init` y los datos seed
de clínicas/pacientes/citas. Mezclar ahí el catálogo Hive y los metadatos de Superset
tendría tres problemas:

1. **Acoplamiento de ciclo de vida**: un `docker compose down -v`, un reset de la OLTP o
   una migración del esquema médico afectaría también al catálogo y a los dashboards.
2. **Permisos y RLS**: las tablas del metastore no son tenant tables; meterlas en la base
   con RLS y roles propios obligaría a relajar la política de seguridad o a crear excepciones.
3. **Aislamiento de consumo**: Superset no debe poder ver la base clínica "por accidente"
   al configurar una conexión. El usuario `analytics` solo existe en la base analítica.

El contenedor `analytics-postgres` es liviano, usa credenciales propias y un volumen
independiente (`analytics_postgres_data`). El script
`db/analytics-init/01-superset-db.sh` crea el role y la base de Superset en el primer
arranque del volumen. `SUPERSET__SQLALCHEMY_DATABASE_URI` apunta a esa base; Superset
**no la consulta como warehouse**, solo como almacén de sus propios metadatos.

Alternativas evaluadas y descartadas:

| Alternativa | Por qué se descartó |
|---|---|
| Reutilizar `bd` con bases `hive_metastore` y `superset` | Quita un contenedor, pero acopla catálogo y metadatos al ciclo de vida y a los permisos de la OLTP. |
| Derby embebido para el metastore + SQLite para Superset | Quita el contenedor, pero Derby es de una sola conexión y SQLite no es recomendable para Superset; es la opción menos robusta. |

---

## 4. ¿Por qué un Dockerfile para Hive?

La imagen oficial `apache/hive:3.1.3` incluye `postgresql-9.4.1208.jre7.jar`. Ese driver
no entiende **SCRAM-SHA-256** (`authentication type 10`), que es el método por defecto
de PostgreSQL 16. El error era:

```
org.apache.hadoop.hive.metastore.HiveMetaException: Failed to get schema version.
Underlying cause: org.postgresql.util.PSQLException : The authentication type 10 is not supported.
```

`analytics/hive/Dockerfile.hive` resuelve eso en tiempo de build:

```dockerfile
ARG HIVE_VERSION=3.1.3
FROM apache/hive:${HIVE_VERSION}
USER root
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/postgresql-42.7.4.jar
RUN chmod 644 /opt/hive/lib/postgresql-42.7.4.jar \
 && rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar
USER hive
```

Detalles no obvios:

- `ADD` desde URL deja el JAR con permisos `600` de root; sin el `chmod 644`, el usuario
  `hive` da `ClassNotFoundException: org.postgresql.Driver`.
- Se elimina el JAR viejo para evitar dos implementaciones de `org.postgresql.Driver` en
  el classpath.
- No se puede hacer en el `entrypoint` del compose: `/opt/hive/lib` es propiedad de root
  y la imagen no trae `curl`. En build es reproducible y no depende de red en cada arranque.
- `HIVE_VERSION` se pasa como build arg desde `TAG_HIVE` del `.env`.

El `entrypoint` del compose genera `hive-site.xml` desde variables de entorno en
`/tmp/hive-conf` y usa `HIVE_CUSTOM_CONF_DIR` (mecanismo soportado por la imagen).
Además:

- define `SERVICE_NAME=metastore` (la imagen no lo trae por defecto);
- usa `hive.exec.scratchdir=/tmp/hive-scratch` porque `/tmp/hive` es de root y no escribible;
- inicializa el esquema solo si `schematool -info` no reporta la versión `3.1.0`,
  por lo que sobrevive a reinicios y a `down`/`up`.

Alternativa descartada: configurar `md5` en `analytics-postgres` y rehashear la
contraseña del usuario en el init. Evita el Dockerfile, pero mantiene el driver 9.4 y es
más frágil ante futuros cambios de autenticación.

---

## 5. ¿Por qué un Dockerfile para Superset?

La imagen **de producción** `apache/superset:4.1.1` solo trae `/usr/bin/run-server.sh`.
No incluye `/app/docker/docker-init.sh` ni `docker-bootstrap.sh` (eso pertenece al target
`dev` del build de Superset) y, por supuesto, no trae el driver para conectarse a Spark
SQL. Por eso `analytics/superset/Dockerfile.superset`:

```dockerfile
ARG SUPERSET_VERSION=4.1.1
FROM apache/superset:${SUPERSET_VERSION}
USER root
RUN pip install --no-cache-dir pyhive==0.7.0 thrift==0.20.0 pure-sasl==0.6.2 \
 && pip install --no-cache-dir --no-deps thrift-sasl==0.4.3
COPY analytics/superset/superset-entrypoint.sh /usr/local/bin/superset-entrypoint.sh
RUN chmod +x /usr/local/bin/superset-entrypoint.sh
USER superset
ENTRYPOINT ["/usr/local/bin/superset-entrypoint.sh"]
CMD ["/usr/bin/run-server.sh"]
```

Detalles no obvios:

- Con solo `pyhive`, la conexión falla con `ModuleNotFoundError: No module named 'thrift_sasl'`.
- Instalar `thrift-sasl` con dependencias normales jala `sasl`, que compila una extensión C++
  y falla porque la imagen no trae `g++`. Se instala `pure-sasl` y luego `thrift-sasl`
  con `--no-deps`: el backend puro Python es suficiente para `auth=NONE`.
- `superset-entrypoint.sh` ejecuta `superset db upgrade`, crea el usuario admin con
  `ADMIN_PASSWORD` (idempotente) y `superset init`, y después `exec "$@"` arranca gunicorn.
  Sin ese script, Superset quedaría sin esquema ni usuario y no sería usable.
- `SUPERSET_VERSION` se pasa como build arg desde `TAG_SUPERSET` del `.env`.

Alternativa descartada: instalar los pip y ejecutar la inicialización desde `command:`
en el compose. Evita el Dockerfile, pero reinstala en cada arranque, depende de red y
hace el `command:` mucho más largo y frágil.

---

## 6. Arranque y verificación

No hay comandos nuevos:

```bash
docker compose up -d --build
```

En un clone nuevo, antes: `cp .env.example .env` (en esta máquina el `.env` ya está
actualizado). `docker compose up -d --build --wait` espera a que los diez contenedores
estén `healthy`. Superset tarda un par de minutos la primera vez y la API espera a él.

Verificación usada al implementar:

- `docker compose ps`: los 10 servicios `healthy`.
- `curl localhost:8080/health` → `{"status":"healthy"}`; `/ready` → `{"status":"ready"}`.
- `curl localhost:8088/health` → HTTP 200.
- Desde dentro de Superset, con PyHive contra `spark-thrift-server:10000`:
  `SHOW DATABASES` devolvió `default`.
- `CREATE DATABASE medicitas_check` creó `medicitas_check.db` dentro de
  `analytics/warehouse/`, comprobando que el catálogo y el volumen son compartidos por
  metastore, Spark y el Thrift Server. La base de prueba se eliminó después.

> Nota: `docker compose down -v` borra `analytics_postgres_data` (catálogo Hive y
> metadatos Superset). `analytics/warehouse/` es bind mount y no se borra con `-v`.
