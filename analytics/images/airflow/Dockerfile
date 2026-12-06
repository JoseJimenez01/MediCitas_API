ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12 AS airflow-base

# PySpark 3.5.10 para los DAGs de transformacion y provider de Spark compatible
# (5.3.2 exige pyspark>=3.5.2; el 6.x ya exige Spark 4).
# Debian trixie (base de Airflow 3.4) trae Java 21, soportado por Spark 3.5.1+.
USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
  && rm -rf /var/lib/apt/lists/*
COPY analytics/pipelines/requirements.txt /tmp/pipeline-requirements.txt

# La imagen de Airflow exige instalar paquetes Python como usuario airflow.
USER airflow
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "apache-airflow-providers-apache-spark==5.3.2" \
      "pyspark==3.5.10" \
      -r /tmp/pipeline-requirements.txt

USER root
COPY analytics/images/airflow/entrypoint.sh /usr/local/bin/airflow-entrypoint.sh
RUN chmod +x /usr/local/bin/airflow-entrypoint.sh
USER airflow

# -----------------------------------------------------------------------------
# Etapa autocontenida de pruebas OLAP (159 pruebas en un unico pytest):
#   docker build -f analytics/images/airflow/Dockerfile --target olap-tests -t medicitas-olap-tests .
#   docker run --rm --network host medicitas-olap-tests
# -----------------------------------------------------------------------------
FROM airflow-base AS olap-tests

USER airflow
RUN pip install --no-cache-dir "pytest==8.3.5"

COPY --chown=airflow:0 analytics/dags /opt/airflow/dags
COPY --chown=airflow:0 analytics/pipelines /opt/medicitas/pipelines
COPY --chown=airflow:0 analytics/benchmark /opt/medicitas/benchmark
COPY --chown=airflow:0 analytics/sql /opt/medicitas/sql
COPY --chown=airflow:0 analytics/superset /opt/medicitas/superset
COPY --chown=airflow:0 analytics/tests /opt/medicitas/tests

ENV PYTHONPATH=/opt/medicitas/pipelines:/opt/medicitas:/opt/medicitas/tests/unit \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow-tests.db \
    POSTGRES_HOST=localhost \
    POSTGRES_PORT=5432 \
    POSTGRES_DB=medicitasdb \
    OLAP_DB_USER=medicitas_olap \
    TEST_DB_ADMIN_USER=postgres \
    TEST_API_BASE_URL=http://localhost:8080 \
    TEST_KEYCLOAK_TOKEN_URL=http://localhost:8081/realms/medicitas/protocol/openid-connect/token \
    TEST_CLIENT_ID=medicitas-api \
    SUPERSET_BASE_URL=http://localhost:8088 \
    SUPERSET_ADMIN_USER=admin \
    MEDICITAS_CONTROL=/tmp/medicitas-control-tests \
    MEDICITAS_METRICS_DIR=/tmp/medicitas-metrics-tests \
    OLAP_DATA_DIR=/tmp/medicitas-olap-tests \
    MEDICITAS_WAREHOUSE_DIR=/tmp/medicitas-warehouse-tests \
    MEDICITAS_REJECTS_DIR=/tmp/medicitas-warehouse-tests/rejects

RUN airflow db migrate

ENTRYPOINT ["pytest", "-W", "ignore::ResourceWarning", "-o", "cache_dir=/tmp/.pytest_cache", "-v", "/opt/medicitas/tests"]

# Etapa final por defecto: servicio Airflow runtime.
FROM airflow-base AS airflow
