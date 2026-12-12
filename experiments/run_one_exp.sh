#!/bin/sh
set -e
EXP="$1"
W="$2"
RUNS="$3"
WARMUP="${4:-0}"
H=$(hostname -i)
exec /opt/spark/bin/spark-submit \
  --master spark://spark-master.bigdata.svc.cluster.local:7077 \
  --conf spark.driver.host="$H" \
  --conf spark.network.timeout=600s \
  --conf spark.executor.heartbeatInterval=60s \
  --driver-memory 700m \
  --executor-memory 1000m \
  --executor-cores 2 \
  /tmp/run_spark_experiments.py \
  --experiment "$EXP" \
  --workers-label "$W" \
  --warmup "$WARMUP" \
  --runs "$RUNS" \
  --out-dir /tmp/exp_out
