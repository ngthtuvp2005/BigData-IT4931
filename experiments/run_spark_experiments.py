"""Run Spark experiments: json-vs-parquet, partitioning, data-scale, scale-out, fault-tolerance, execution-plan."""

from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
import time
import urllib.request
from typing import Callable, List, Tuple

from pyspark.sql import SparkSession, functions as F, types as T


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run Topic 3 system experiments on Spark + Iceberg")
    p.add_argument(
        "--experiment",
        required=True,
        choices=["json-vs-parquet", "partitioning", "data-scale", "scale-out", "fault-tolerance", "execution-plan"],
    )
    p.add_argument("--runs", type=int, default=3, help="Number of timed repetitions (default: 3)")
    p.add_argument("--warmup", type=int, default=0, help="Number of untimed warm-up runs before measurement (default: 0)")
    p.add_argument("--workers-label", type=int, default=2, help="Number of Spark workers for logging/worker-seconds")
    p.add_argument("--start-date", default="2025-01-01")
    p.add_argument("--end-date", default="2025-01-15")
    p.add_argument("--out-dir", default="/tmp/exp_out")
    p.add_argument("--s3-endpoint", default=os.getenv("S3_ENDPOINT", "http://minio.bigdata.svc.cluster.local:9000"))
    p.add_argument("--s3-access-key", default=os.getenv("S3_ACCESS_KEY", "minioadmin"))
    p.add_argument("--s3-secret-key", default=os.getenv("S3_SECRET_KEY", "minioadmin123"))
    p.add_argument("--raw-bucket", default=os.getenv("RAW_BUCKET", "gharchive-raw"))
    p.add_argument("--catalog-uri", default=os.getenv("ICEBERG_CATALOG_URI", "http://iceberg-rest.bigdata.svc.cluster.local:8181"))
    p.add_argument("--warehouse", default=os.getenv("ICEBERG_WAREHOUSE", "s3://gharchive-warehouse/iceberg"))
    p.add_argument("--namespace", default=os.getenv("ICEBERG_NAMESPACE", "gharchive"))
    return p.parse_args()


def build_spark(args: argparse.Namespace) -> SparkSession:
    return (
        SparkSession.builder.appName(f"Exp-{args.experiment}-w{args.workers_label}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "rest")
        .config("spark.sql.catalog.iceberg.uri", args.catalog_uri)
        .config("spark.sql.catalog.iceberg.warehouse", args.warehouse)
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", args.s3_endpoint)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.sql.catalog.iceberg.s3.access-key-id", args.s3_access_key)
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", args.s3_secret_key)
        .config("spark.sql.catalog.iceberg.client.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.endpoint", args.s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", args.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", args.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .getOrCreate()
    )


def time_fn(fn: Callable[[], object], runs: int) -> Tuple[List[float], object]:
    times: List[float] = []
    last_val = None
    for i in range(runs):
        t0 = time.perf_counter()
        last_val = fn()
        dt_sec = round(time.perf_counter() - t0, 3)
        times.append(dt_sec)
        print(f"    run {i + 1}/{runs}: {dt_sec}s", flush=True)
    return times, last_val


def summarize_times(times: List[float], workers: int) -> dict:
    p50 = round(statistics.median(times), 3)
    return {
        "runs": len(times),
        "times_sec": times,
        "p50_sec": p50,
        "min_sec": min(times),
        "max_sec": max(times),
        "worker_seconds": round(p50 * workers, 3),
    }


def write_json(path: str, payload: dict) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, default=str)
    print(f"[exp] Wrote {path}", flush=True)


def exp_json_vs_parquet(spark: SparkSession, args: argparse.Namespace) -> None:
    """Compare Raw JSON (.json.gz) vs Iceberg/Parquet on same date slice with Correctness Gate."""
    ns = args.namespace
    # Use a 2-day slice (start_date..end_date) so Raw JSON scan finishes in practical time
    raw_paths = []
    import datetime as dt

    cur = dt.date.fromisoformat(args.start_date)
    end = dt.date.fromisoformat(args.end_date)
    while cur <= end:
        raw_paths.append(f"s3a://{args.raw_bucket}/raw/year={cur.year:04d}/month={cur.month:02d}/day={cur.day:02d}/*.json.gz")
        cur += dt.timedelta(days=1)

    raw_schema = T.StructType(
        [
            T.StructField("id", T.StringType(), True),
            T.StructField("type", T.StringType(), True),
            T.StructField("created_at", T.StringType(), True),
            T.StructField("actor", T.StructType([T.StructField("id", T.LongType(), True)]), True),
            T.StructField("repo", T.StructType([T.StructField("id", T.LongType(), True)]), True),
        ]
    )

    def run_raw_q1():
        df = spark.read.schema(raw_schema).json(raw_paths)
        return sorted([(r["type"], r["cnt"]) for r in df.groupBy("type").agg(F.count("*").alias("cnt")).collect()])

    def run_ice_q1():
        df = spark.table(f"iceberg.{ns}.events_core").filter(
            (F.col("event_date") >= args.start_date) & (F.col("event_date") <= args.end_date)
        )
        return sorted([(r["event_type"], r["cnt"]) for r in df.groupBy("event_type").agg(F.count("*").alias("cnt")).collect()])

    def run_raw_q2():
        df = spark.read.schema(raw_schema).json(raw_paths)
        r = df.agg(
            F.count("*").alias("rows"),
            F.countDistinct("actor.id").alias("actors"),
            F.countDistinct("repo.id").alias("repos"),
        ).collect()[0]
        return (int(r["rows"]), int(r["actors"]), int(r["repos"]))

    def run_ice_q2():
        df = spark.table(f"iceberg.{ns}.events_core").filter(
            (F.col("event_date") >= args.start_date) & (F.col("event_date") <= args.end_date)
        )
        r = df.agg(
            F.count("*").alias("rows"),
            F.countDistinct("actor_id").alias("actors"),
            F.countDistinct("repo_id").alias("repos"),
        ).collect()[0]
        return (int(r["rows"]), int(r["actors"]), int(r["repos"]))

    print("[exp] Q1: Event count by type - Raw JSON")
    t_raw_q1, v_raw_q1 = time_fn(run_raw_q1, args.runs)
    print("[exp] Q1: Event count by type - Iceberg/Parquet")
    t_ice_q1, v_ice_q1 = time_fn(run_ice_q1, args.runs)

    print("[exp] Q2: Distinct actors & repos - Raw JSON")
    t_raw_q2, v_raw_q2 = time_fn(run_raw_q2, args.runs)
    print("[exp] Q2: Distinct actors & repos - Iceberg/Parquet")
    t_ice_q2, v_ice_q2 = time_fn(run_ice_q2, args.runs)

    # Iceberg file size for this date range
    ice_files = spark.sql(
        f"""
        SELECT COUNT(*) AS file_count, SUM(file_size_in_bytes) AS total_bytes, SUM(record_count) AS total_rows
        FROM iceberg.{ns}.events_core.files
        """
    ).collect()[0]

    result = {
        "experiment": "json-vs-parquet",
        "date_range": f"{args.start_date}..{args.end_date}",
        "workers": args.workers_label,
        "q1_event_type_agg": {
            "raw_json": summarize_times(t_raw_q1, args.workers_label),
            "iceberg_parquet": summarize_times(t_ice_q1, args.workers_label),
            "speedup_x": round(statistics.median(t_raw_q1) / max(statistics.median(t_ice_q1), 0.001), 2),
            "correctness_match": v_raw_q1 == v_ice_q1,
        },
        "q2_distinct_actors_repos": {
            "raw_json": summarize_times(t_raw_q2, args.workers_label),
            "iceberg_parquet": summarize_times(t_ice_q2, args.workers_label),
            "speedup_x": round(statistics.median(t_raw_q2) / max(statistics.median(t_ice_q2), 0.001), 2),
            "correctness_match": v_raw_q2 == v_ice_q2,
            "raw_counts": v_raw_q2,
            "iceberg_counts": v_ice_q2,
        },
        "iceberg_table_stats": {
            "file_count": int(ice_files["file_count"] or 0),
            "total_bytes": int(ice_files["total_bytes"] or 0),
            "total_rows": int(ice_files["total_rows"] or 0),
        },
    }
    write_json(os.path.join(args.out_dir, "json_vs_parquet.json"), result)


def exp_partitioning(spark: SparkSession, args: argparse.Namespace) -> None:
    """Compare Layout A (event_date) vs Layout B (event_date, event_type)."""
    ns = args.namespace
    t_a = f"iceberg.{ns}.events_core"
    t_b = f"iceberg.{ns}.events_core_by_type"

    def file_stats(tbl: str) -> dict:
        r = spark.sql(
            f"""
            SELECT
                COUNT(*) AS file_count,
                SUM(file_size_in_bytes) AS total_bytes,
                MIN(file_size_in_bytes) AS min_bytes,
                PERCENTILE_APPROX(file_size_in_bytes, 0.5) AS median_bytes,
                MAX(file_size_in_bytes) AS max_bytes,
                SUM(CASE WHEN file_size_in_bytes < 1048576 THEN 1 ELSE 0 END) AS small_files_lt_1mb
            FROM {tbl}.files
            """
        ).collect()[0]
        return {k: int(r[k] or 0) for k in r.asDict().keys()}

    # Restrict to overlapping dates between both tables for fair comparison
    common_dates = spark.sql(
        f"""
        SELECT MIN(d) AS min_d, MAX(d) AS max_d, COUNT(*) AS days
        FROM (
            SELECT DISTINCT event_date AS d FROM {t_a}
            INTERSECT
            SELECT DISTINCT event_date AS d FROM {t_b}
        )
        """
    ).collect()[0]
    min_d, max_d, n_days = str(common_dates["min_d"]), str(common_dates["max_d"]), int(common_dates["days"])
    print(f"[exp] Partitioning common date range: {min_d}..{max_d} ({n_days} days)", flush=True)

    # Selective query by event_type (benefits from pruning on Layout B)
    def q_selective(tbl: str):
        return (
            spark.table(tbl)
            .filter((F.col("event_date") >= min_d) & (F.col("event_date") <= max_d) & (F.col("event_type") == "PullRequestEvent"))
            .agg(F.count("*").alias("c"), F.countDistinct("repo_id").alias("r"))
            .collect()[0]
            .asDict()
        )

    # Full-table aggregation across all event types (Layout B suffers from small-file overhead)
    def q_full(tbl: str):
        return (
            spark.table(tbl)
            .filter((F.col("event_date") >= min_d) & (F.col("event_date") <= max_d))
            .groupBy("event_date")
            .agg(F.count("*").alias("c"), F.countDistinct("actor_id").alias("a"))
            .orderBy("event_date")
            .collect()
        )

    print("[exp] Selective query (PullRequestEvent) - Layout A (event_date)")
    ta_sel, va_sel = time_fn(lambda: q_selective(t_a), args.runs)
    print("[exp] Selective query (PullRequestEvent) - Layout B (event_date, event_type)")
    tb_sel, vb_sel = time_fn(lambda: q_selective(t_b), args.runs)

    print("[exp] Full scan query (daily active actors) - Layout A (event_date)")
    ta_full, va_full = time_fn(lambda: q_full(t_a), args.runs)
    print("[exp] Full scan query (daily active actors) - Layout B (event_date, event_type)")
    tb_full, vb_full = time_fn(lambda: q_full(t_b), args.runs)

    result = {
        "experiment": "partitioning",
        "workers": args.workers_label,
        "layout_a_event_date_files": file_stats(t_a),
        "layout_b_date_type_files": file_stats(t_b),
        "selective_pr_query": {
            "layout_a": summarize_times(ta_sel, args.workers_label),
            "layout_b": summarize_times(tb_sel, args.workers_label),
            "correctness_match": va_sel == vb_sel,
            "result": va_sel,
        },
        "full_daily_scan": {
            "layout_a": summarize_times(ta_full, args.workers_label),
            "layout_b": summarize_times(tb_full, args.workers_label),
            "correctness_match": [r.asDict() for r in va_full] == [r.asDict() for r in vb_full],
        },
    }
    write_json(os.path.join(args.out_dir, "partitioning.json"), result)


def exp_data_scale(spark: SparkSession, args: argparse.Namespace) -> None:
    """Measure representative analytical aggregation on growing event volumes."""
    ns = args.namespace
    dates = [r["event_date"] for r in spark.sql(f"SELECT DISTINCT event_date FROM iceberg.{ns}.events_core ORDER BY event_date").collect()]
    if not dates:
        raise RuntimeError("events_core is empty")

    # Build 3 increasing slices (e.g. ~20%, ~60%, 100% of available days)
    n = len(dates)
    cut_points = sorted(set([max(1, n // 5), max(1, (n * 3) // 5), n]))
    slices = []
    for k in cut_points:
        end_d = dates[k - 1]
        df_slice = spark.table(f"iceberg.{ns}.events_core").filter(F.col("event_date") <= F.lit(end_d))
        row_cnt = df_slice.count()

        def run_q():
            return (
                df_slice.groupBy("repo_id")
                .agg(
                    F.count("*").alias("events"),
                    F.countDistinct("actor_id").alias("actors"),
                )
                .filter(F.col("events") >= 50)
                .count()
            )

        print(f"[exp] Data scale slice: {k} days (<= {end_d}, {row_cnt:,} events)")
        times, out_repos = time_fn(run_q, args.runs)
        s = summarize_times(times, args.workers_label)
        s.update({"days": k, "end_date": str(end_d), "event_count": row_cnt, "active_repos_ge50": out_repos})
        slices.append(s)

    write_json(os.path.join(args.out_dir, "data_scale.json"), {"experiment": "data-scale", "workers": args.workers_label, "slices": slices})


def fetch_stage_task_metrics(spark: SparkSession) -> list:
    """Fetch per-stage task runtime/shuffle distributions from local Spark UI REST API (port 4040)."""
    app_id = spark.sparkContext.applicationId
    url = f"http://127.0.0.1:4040/api/v1/applications/{app_id}/stages?details=true"
    try:
        with urllib.request.urlopen(url, timeout=15) as resp:
            stages = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return [{"error": str(exc)}]

    out = []
    for st in sorted(stages, key=lambda x: (x.get("stageId", -1), x.get("attemptId", 0))):
        tasks = list((st.get("tasks") or {}).values())
        runtimes = sorted(int(t.get("duration", 0)) for t in tasks if t.get("status") == "SUCCESS")
        shuf_read = sorted(int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("remoteBytesRead", 0))
                           + int((t.get("taskMetrics") or {}).get("shuffleReadMetrics", {}).get("localBytesRead", 0))
                           for t in tasks if t.get("status") == "SUCCESS")

        def pct(arr, p):
            if not arr:
                return 0
            idx = min(len(arr) - 1, max(0, int(round((len(arr) - 1) * p))))
            return arr[idx]

        out.append({
            "stageId": st.get("stageId"),
            "attemptId": st.get("attemptId"),
            "name": st.get("name"),
            "status": st.get("status"),
            "numTasks": st.get("numTasks"),
            "numCompleteTasks": st.get("numCompleteTasks"),
            "numFailedTasks": st.get("numFailedTasks"),
            "executorRunTimeMs": st.get("executorRunTime"),
            "inputBytes": st.get("inputBytes"),
            "shuffleReadBytes": st.get("shuffleReadBytes"),
            "shuffleWriteBytes": st.get("shuffleWriteBytes"),
            "taskDurationMs": {
                "min": pct(runtimes, 0.0),
                "p25": pct(runtimes, 0.25),
                "p50": pct(runtimes, 0.50),
                "p75": pct(runtimes, 0.75),
                "p95": pct(runtimes, 0.95),
                "max": pct(runtimes, 1.0),
                "max_to_p50_ratio": round(pct(runtimes, 1.0) / max(pct(runtimes, 0.50), 1), 2),
            },
            "taskShuffleReadBytes": {
                "p50": pct(shuf_read, 0.50),
                "p95": pct(shuf_read, 0.95),
                "max": pct(shuf_read, 1.0),
            },
        })
    return out


def exp_scale_or_fault(spark: SparkSession, args: argparse.Namespace) -> None:
    """Heavy aggregation across all data for scale-out (1->2->4 workers) or fault-tolerance (kill 1 worker)."""
    ns = args.namespace
    df = spark.table(f"iceberg.{ns}.events_core")

    def heavy_agg():
        res = (
            df.groupBy("repo_id", "event_type")
            .agg(
                F.count("*").alias("cnt"),
                F.countDistinct("actor_id").alias("uniq_actors"),
            )
            .agg(
                F.count("*").alias("groups"),
                F.sum("cnt").alias("total_events"),
                F.sum("uniq_actors").alias("sum_uniq_actors"),
            )
            .collect()[0]
        )
        return {k: int(res[k] or 0) for k in res.asDict().keys()}

    print(f"[exp] Running {args.experiment} with workers={args.workers_label}, warmup={args.warmup}, runs={args.runs}", flush=True)
    warmup_times: List[float] = []
    for wi in range(args.warmup):
        t0 = time.perf_counter()
        _ = heavy_agg()
        wdt = round(time.perf_counter() - t0, 3)
        warmup_times.append(wdt)
        print(f"  [warmup {wi+1}/{args.warmup}] {wdt:.3f}s", flush=True)

    times, checksum = time_fn(heavy_agg, args.runs)
    stage_metrics = fetch_stage_task_metrics(spark)
    payload = {
        "experiment": args.experiment,
        "workers": args.workers_label,
        "warmup_runs": args.warmup,
        "warmup_times_sec": warmup_times,
        "timing": summarize_times(times, args.workers_label),
        "checksum": checksum,
        "stage_metrics": stage_metrics,
    }
    fname = f"{args.experiment}_w{args.workers_label}.json"
    write_json(os.path.join(args.out_dir, fname), payload)


def exp_execution_plan(spark: SparkSession, args: argparse.Namespace) -> None:
    """Capture Spark formatted physical plan + key-skew evidence + stage task duration metrics."""
    ns = args.namespace
    df = spark.table(f"iceberg.{ns}.events_core")
    agg_df = (
        df.groupBy("repo_id", "event_type")
        .agg(
            F.count("*").alias("events"),
            F.countDistinct("actor_id").alias("unique_actors"),
        )
        .orderBy(F.desc("events"))
    )

    plan_str = agg_df._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    os.makedirs(args.out_dir, exist_ok=True)
    plan_path = os.path.join(args.out_dir, "physical_plan.txt")
    with open(plan_path, "w", encoding="utf-8") as f:
        f.write(plan_str)

    # Execute aggregation once so Spark UI records actual per-stage task timings
    _ = agg_df.limit(10).collect()
    stage_metrics = fetch_stage_task_metrics(spark)

    # Quantify natural key skew grouped strictly by repo_id (avoid double-counting renamed repos)
    repo_counts = df.groupBy("repo_id").agg(F.count("*").alias("events"), F.max("repo_name").alias("repo_name"))
    quantiles = repo_counts.approxQuantile("events", [0.5, 0.9, 0.99, 0.999], 0.001)
    top_repos = [r.asDict() for r in repo_counts.orderBy(F.desc("events")).limit(10).collect()]
    total_events = df.count()
    total_distinct_repo_ids = repo_counts.count()
    total_repo_name_pairs = df.select("repo_id", "repo_name").distinct().count()

    write_json(
        os.path.join(args.out_dir, "skew_evidence.json"),
        {
            "experiment": "execution-plan",
            "total_events": total_events,
            "total_repos": total_distinct_repo_ids,
            "total_repo_name_pairs": total_repo_name_pairs,
            "renamed_repo_extra_pairs": total_repo_name_pairs - total_distinct_repo_ids,
            "repo_event_quantiles": {
                "p50": quantiles[0],
                "p90": quantiles[1],
                "p99": quantiles[2],
                "p999": quantiles[3],
            },
            "top_10_hottest_repos": top_repos,
            "plan_file": plan_path,
            "stage_task_metrics": stage_metrics,
        },
    )


def main() -> None:
    args = parse_args()
    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.experiment == "json-vs-parquet":
            exp_json_vs_parquet(spark, args)
        elif args.experiment == "partitioning":
            exp_partitioning(spark, args)
        elif args.experiment == "data-scale":
            exp_data_scale(spark, args)
        elif args.experiment in ("scale-out", "fault-tolerance"):
            exp_scale_or_fault(spark, args)
        elif args.experiment == "execution-plan":
            exp_execution_plan(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
