ARG SUPERSET_VERSION=4.1.1
FROM apache/superset:${SUPERSET_VERSION}

USER root
RUN pip install --no-cache-dir \
    pyhive==0.7.0 thrift==0.20.0 pure-sasl==0.6.2 psycopg2-binary==2.9.10 \
 && pip install --no-cache-dir --no-deps thrift-sasl==0.4.3
COPY analytics/images/superset/entrypoint.sh /usr/local/bin/superset-entrypoint.sh
RUN chmod +x /usr/local/bin/superset-entrypoint.sh
USER superset

ENTRYPOINT ["/usr/local/bin/superset-entrypoint.sh"]
CMD ["/usr/bin/run-server.sh"]
