FROM python:3.12-slim

WORKDIR /app

COPY analytics/images/extractor/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

# Se conserva el paquete `olap.extract` (PYTHONPATH=/app) para no cambiar el
# contrato de ejecución: `python -m olap.extract`.
COPY analytics/pipelines/olap/ /app/olap/
COPY analytics/tests/ /app/tests/

ENV PYTHONPATH=/app
ENV OLAP_DATA_DIR=/opt/medicitas/olap

ENTRYPOINT ["python", "-m", "olap.extract"]
