#!/bin/sh
set -e
EXP="$1"
W="$2"
RUNS="$3"
H=$(hostname -i)
exec /opt/spark/bin/spark-submit \
  --master spark://spark-master.bigdata.svc.cluster.local:7077 \
  --conf spark.driver.host="$H" \
  --driver-memory 700m \
  --executor-memory 850m \
  --executor-cores 2 \
  /tmp/run_spark_experiments.py \
  --experiment "$EXP" \
  --workers-label "$W" \
  --runs "$RUNS" \
  --out-dir /tmp/exp_out
