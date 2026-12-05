ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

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
