FROM python:3.12-slim

WORKDIR /app

COPY analytics/pipelines/requirements.txt /tmp/pipeline-requirements.txt
COPY analytics/images/extractor/requirements.txt /tmp/test-requirements.txt
RUN pip install --no-cache-dir \
      -r /tmp/pipeline-requirements.txt \
      -r /tmp/test-requirements.txt \
  && rm -f /tmp/pipeline-requirements.txt /tmp/test-requirements.txt

# Fases del pipeline: la imagen trae extracción, carga (para el wrapper con lock)
# y la configuración compartida. El CLI se invoca con `python -m extract`.
COPY analytics/pipelines/config.py /app/config.py
COPY analytics/pipelines/observability.py /app/observability.py
COPY analytics/pipelines/extract/ /app/extract/
COPY analytics/pipelines/validate/ /app/validate/
COPY analytics/pipelines/load/ /app/load/
COPY analytics/tests/ /app/tests/

ENV PYTHONPATH=/app
ENV OLAP_DATA_DIR=/opt/medicitas/olap

ENTRYPOINT ["python", "-m", "extract"]
