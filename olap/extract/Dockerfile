FROM python:3.12-slim

WORKDIR /app

COPY olap/extract/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

COPY olap/ /app/olap/

ENV PYTHONPATH=/app
ENV OLAP_DATA_DIR=/opt/medicitas/olap

ENTRYPOINT ["python", "-m", "olap.extract"]
