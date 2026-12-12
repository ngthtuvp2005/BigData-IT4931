#!/bin/sh
set -e
H=$(hostname -i)
SUB="/opt/spark/bin/spark-submit --master spark://spark-master.bigdata.svc.cluster.local:7077 --conf spark.driver.host=$H --driver-memory 700m --executor-memory 1500m --executor-cores 4"

echo "=== 1. Experiment: json-vs-parquet (2025-01-01..2025-01-02) ==="
$SUB /tmp/run_spark_experiments.py --experiment json-vs-parquet --start-date 2025-01-01 --end-date 2025-01-02 --runs 3 --out-dir /tmp/exp_out

echo "=== 2. Experiment: partitioning (overlapping days) ==="
$SUB /tmp/run_spark_experiments.py --experiment partitioning --runs 3 --out-dir /tmp/exp_out

echo "=== 3. Experiment: data-scale (3 -> 9 -> 15 days) ==="
$SUB /tmp/run_spark_experiments.py --experiment data-scale --runs 3 --out-dir /tmp/exp_out

echo "=== 4. Experiment: execution-plan & skew ==="
$SUB /tmp/run_spark_experiments.py --experiment execution-plan --runs 1 --out-dir /tmp/exp_out

echo "=== BATCH 1 COMPLETE ==="
ls -la /tmp/exp_out
