#!/bin/bash
set -euo pipefail

/opt/spark/bin/spark-submit \
  --class org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 \
  --master spark://spark-master:7077 \
  --conf spark.sql.warehouse.dir=file:/opt/warehouse \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.hive.thriftServer.singleSession=false \
  --conf spark.sql.hive.filesourcePartitionFileCacheSize=0 \
  --hiveconf hive.server2.thrift.bind.host=127.0.0.1 \
  --hiveconf hive.server2.thrift.port=10001 \
  spark-internal &
spark_pid=$!

python3 /opt/medicitas/e2-07-09/thrift_gate.py &
gate_pid=$!

trap 'kill "$spark_pid" "$gate_pid" 2>/dev/null || true; wait || true' EXIT
trap 'exit 143' TERM INT
wait -n "$spark_pid" "$gate_pid"
