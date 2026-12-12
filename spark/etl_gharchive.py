"""Spark ETL: parse raw GH Archive .json.gz from MinIO into Iceberg tables."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="GH Archive Raw JSON -> Iceberg Curated ETL")
    p.add_argument("--start-date", required=True, help="YYYY-MM-DD inclusive")
    p.add_argument("--end-date", required=True, help="YYYY-MM-DD inclusive")
    p.add_argument("--also-write-by-type", action="store_true", help="Also write events_core_by_type partitioned by (event_date, event_type)")
    p.add_argument("--s3-endpoint", default=os.getenv("S3_ENDPOINT", "http://minio.bigdata.svc.cluster.local:9000"))
    p.add_argument("--s3-access-key", default=os.getenv("S3_ACCESS_KEY", "minioadmin"))
    p.add_argument("--s3-secret-key", default=os.getenv("S3_SECRET_KEY", "minioadmin123"))
    p.add_argument("--raw-bucket", default=os.getenv("RAW_BUCKET", "gharchive-raw"))
    p.add_argument("--catalog-uri", default=os.getenv("ICEBERG_CATALOG_URI", "http://iceberg-rest.bigdata.svc.cluster.local:8181"))
    p.add_argument("--warehouse", default=os.getenv("ICEBERG_WAREHOUSE", "s3://gharchive-warehouse/iceberg"))
    p.add_argument("--namespace", default=os.getenv("ICEBERG_NAMESPACE", "gharchive"))
    p.add_argument("--quality-out", default="", help="Optional path inside driver to write quality metrics JSON")
    return p.parse_args()


def build_spark(args: argparse.Namespace) -> SparkSession:
    return (
        SparkSession.builder.appName(f"GHArchive-ETL-{args.start_date}-to-{args.end_date}")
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
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


# Explicit schema for common fields + payload extracted as raw JSON string for type-specific parsing
RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.StringType(), True),
        T.StructField("type", T.StringType(), True),
        T.StructField("public", T.BooleanType(), True),
        T.StructField("created_at", T.StringType(), True),
        T.StructField(
            "actor",
            T.StructType(
                [
                    T.StructField("id", T.LongType(), True),
                    T.StructField("login", T.StringType(), True),
                ]
            ),
            True,
        ),
        T.StructField(
            "repo",
            T.StructType(
                [
                    T.StructField("id", T.LongType(), True),
                    T.StructField("name", T.StringType(), True),
                ]
            ),
            True,
        ),
        T.StructField(
            "org",
            T.StructType(
                [
                    T.StructField("id", T.LongType(), True),
                    T.StructField("login", T.StringType(), True),
                ]
            ),
            True,
        ),
        T.StructField("payload", T.StringType(), True),
        T.StructField("_corrupt_record", T.StringType(), True),
    ]
)

PUSH_PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("push_id", T.LongType(), True),
        T.StructField("size", T.IntegerType(), True),
        T.StructField("distinct_size", T.IntegerType(), True),
        T.StructField("ref", T.StringType(), True),
    ]
)

PR_PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("action", T.StringType(), True),
        T.StructField("number", T.LongType(), True),
        T.StructField(
            "pull_request",
            T.StructType(
                [
                    T.StructField("merged", T.BooleanType(), True),
                    T.StructField("additions", T.IntegerType(), True),
                    T.StructField("deletions", T.IntegerType(), True),
                    T.StructField("changed_files", T.IntegerType(), True),
                ]
            ),
            True,
        ),
    ]
)

ISSUE_PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("action", T.StringType(), True),
        T.StructField(
            "issue",
            T.StructType(
                [
                    T.StructField("number", T.LongType(), True),
                    T.StructField("state", T.StringType(), True),
                    T.StructField("comments", T.IntegerType(), True),
                ]
            ),
            True,
        ),
    ]
)


def ensure_tables(spark: SparkSession, ns: str, also_by_type: bool) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{ns}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS iceberg.{ns}.events_core (
            event_id STRING,
            event_type STRING,
            created_at TIMESTAMP,
            event_date DATE,
            event_hour INT,
            actor_id BIGINT,
            actor_login STRING,
            repo_id BIGINT,
            repo_name STRING,
            org_id BIGINT,
            org_login STRING,
            is_public BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ('write.format.default'='parquet', 'write.parquet.compression-codec'='snappy')
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS iceberg.{ns}.push_events (
            event_id STRING,
            created_at TIMESTAMP,
            event_date DATE,
            actor_id BIGINT,
            repo_id BIGINT,
            repo_name STRING,
            push_id BIGINT,
            commit_count INT,
            distinct_commit_count INT,
            ref STRING
        )
        USING iceberg
        PARTITIONED BY (event_date)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS iceberg.{ns}.pr_events (
            event_id STRING,
            created_at TIMESTAMP,
            event_date DATE,
            actor_id BIGINT,
            repo_id BIGINT,
            repo_name STRING,
            action STRING,
            pr_number BIGINT,
            merged BOOLEAN,
            additions INT,
            deletions INT,
            changed_files INT
        )
        USING iceberg
        PARTITIONED BY (event_date)
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS iceberg.{ns}.issue_events (
            event_id STRING,
            created_at TIMESTAMP,
            event_date DATE,
            actor_id BIGINT,
            repo_id BIGINT,
            repo_name STRING,
            action STRING,
            issue_number BIGINT,
            issue_state STRING,
            comments_count INT
        )
        USING iceberg
        PARTITIONED BY (event_date)
        """
    )

    if also_by_type:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS iceberg.{ns}.events_core_by_type (
                event_id STRING,
                event_type STRING,
                created_at TIMESTAMP,
                event_date DATE,
                event_hour INT,
                actor_id BIGINT,
                actor_login STRING,
                repo_id BIGINT,
                repo_name STRING,
                org_id BIGINT,
                org_login STRING,
                is_public BOOLEAN
            )
            USING iceberg
            PARTITIONED BY (event_date, event_type)
            TBLPROPERTIES ('write.format.default'='parquet', 'write.parquet.compression-codec'='snappy')
            """
        )


def process_day(spark: SparkSession, args: argparse.Namespace, day: dt.date) -> dict:
    t0 = time.perf_counter()
    raw_path = f"s3a://{args.raw_bucket}/raw/year={day.year:04d}/month={day.month:02d}/day={day.day:02d}/*.json.gz"
    raw_df = (
        spark.read.schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(raw_path)
    )

    # Single-pass projection: extract needed event-specific fields and drop heavy raw payload before persisting
    staged_df = (
        raw_df.withColumn("p_push", F.when(F.col("type") == "PushEvent", F.from_json("payload", PUSH_PAYLOAD_SCHEMA)))
        .withColumn("p_pr", F.when(F.col("type") == "PullRequestEvent", F.from_json("payload", PR_PAYLOAD_SCHEMA)))
        .withColumn("p_issue", F.when(F.col("type") == "IssuesEvent", F.from_json("payload", ISSUE_PAYLOAD_SCHEMA)))
        .withColumn("created_ts", F.to_timestamp("created_at"))
        .select(
            F.col("_corrupt_record").isNotNull().alias("is_corrupt"),
            F.col("id").alias("event_id"),
            F.col("type").alias("event_type"),
            F.col("created_at").alias("created_at_raw"),
            F.col("created_ts").alias("created_at"),
            F.to_date("created_ts").alias("event_date"),
            F.hour("created_ts").alias("event_hour"),
            F.col("actor.id").alias("actor_id"),
            F.col("actor.login").alias("actor_login"),
            F.col("repo.id").alias("repo_id"),
            F.col("repo.name").alias("repo_name"),
            F.col("org.id").alias("org_id"),
            F.col("org.login").alias("org_login"),
            F.col("public").alias("is_public"),
            F.col("p_push.push_id").alias("push_id"),
            F.col("p_push.size").alias("commit_count"),
            F.col("p_push.distinct_size").alias("distinct_commit_count"),
            F.col("p_push.ref").alias("ref"),
            F.col("p_pr.action").alias("pr_action"),
            F.col("p_pr.number").alias("pr_number"),
            F.col("p_pr.pull_request.merged").alias("pr_merged"),
            F.col("p_pr.pull_request.additions").alias("pr_additions"),
            F.col("p_pr.pull_request.deletions").alias("pr_deletions"),
            F.col("p_pr.pull_request.changed_files").alias("pr_changed_files"),
            F.col("p_issue.action").alias("issue_action"),
            F.col("p_issue.issue.number").alias("issue_number"),
            F.col("p_issue.issue.state").alias("issue_state"),
            F.col("p_issue.issue.comments").alias("issue_comments"),
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    quality_row = staged_df.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.sum(F.when(F.col("is_corrupt"), 1).otherwise(0)).alias("corrupt_rows"),
        F.sum(
            F.when(F.col("event_id").isNull() | F.col("event_type").isNull() | F.col("created_at_raw").isNull(), 1).otherwise(0)
        ).alias("missing_required_rows"),
        F.sum(F.when(F.col("actor_id").isNull(), 1).otherwise(0)).alias("null_actor_rows"),
        F.sum(F.when(F.col("repo_id").isNull(), 1).otherwise(0)).alias("null_repo_rows"),
        F.sum(F.when(F.col("org_id").isNull(), 1).otherwise(0)).alias("null_org_rows"),
    ).collect()[0]

    clean_df: DataFrame = staged_df.filter(
        (~F.col("is_corrupt"))
        & F.col("event_id").isNotNull()
        & F.col("event_type").isNotNull()
        & F.col("created_at").isNotNull()
    )

    core_df = clean_df.select(
        "event_id",
        "event_type",
        "created_at",
        "event_date",
        "event_hour",
        "actor_id",
        "actor_login",
        "repo_id",
        "repo_name",
        "org_id",
        "org_login",
        "is_public",
    ).coalesce(4)

    ns = args.namespace
    core_df.writeTo(f"iceberg.{ns}.events_core").overwritePartitions()

    if args.also_write_by_type:
        spark.table(f"iceberg.{ns}.events_core").filter(F.col("event_date") == F.lit(day)).sortWithinPartitions(
            "event_date", "event_type"
        ).writeTo(f"iceberg.{ns}.events_core_by_type").option("fanout-enabled", "true").overwritePartitions()

    push_df = (
        clean_df.filter(F.col("event_type") == "PushEvent")
        .select(
            "event_id",
            "created_at",
            "event_date",
            "actor_id",
            "repo_id",
            "repo_name",
            "push_id",
            "commit_count",
            "distinct_commit_count",
            "ref",
        )
        .coalesce(2)
    )
    push_df.writeTo(f"iceberg.{ns}.push_events").overwritePartitions()

    pr_df = (
        clean_df.filter(F.col("event_type") == "PullRequestEvent")
        .select(
            "event_id",
            "created_at",
            "event_date",
            "actor_id",
            "repo_id",
            "repo_name",
            F.col("pr_action").alias("action"),
            "pr_number",
            F.col("pr_merged").alias("merged"),
            F.col("pr_additions").alias("additions"),
            F.col("pr_deletions").alias("deletions"),
            F.col("pr_changed_files").alias("changed_files"),
        )
        .coalesce(1)
    )
    pr_df.writeTo(f"iceberg.{ns}.pr_events").overwritePartitions()

    issue_df = (
        clean_df.filter(F.col("event_type") == "IssuesEvent")
        .select(
            "event_id",
            "created_at",
            "event_date",
            "actor_id",
            "repo_id",
            "repo_name",
            F.col("issue_action").alias("action"),
            "issue_number",
            "issue_state",
            F.col("issue_comments").alias("comments_count"),
        )
        .coalesce(1)
    )
    issue_df.writeTo(f"iceberg.{ns}.issue_events").overwritePartitions()
    staged_df.unpersist()

    elapsed = round(time.perf_counter() - t0, 2)
    stats = {
        "date": day.isoformat(),
        "total_rows": int(quality_row["total_rows"] or 0),
        "corrupt_rows": int(quality_row["corrupt_rows"] or 0),
        "missing_required_rows": int(quality_row["missing_required_rows"] or 0),
        "null_actor_rows": int(quality_row["null_actor_rows"] or 0),
        "null_repo_rows": int(quality_row["null_repo_rows"] or 0),
        "null_org_rows": int(quality_row["null_org_rows"] or 0),
        "elapsed_sec": elapsed,
    }
    print(f"[etl] {day.isoformat()} done in {elapsed}s | rows={stats['total_rows']:,} | corrupt={stats['corrupt_rows']}", flush=True)
    return stats


def main() -> None:
    args = parse_args()
    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")
    ensure_tables(spark, args.namespace, args.also_write_by_type)

    d0 = dt.date.fromisoformat(args.start_date)
    d1 = dt.date.fromisoformat(args.end_date)
    all_stats = []
    cur = d0
    while cur <= d1:
        all_stats.append(process_day(spark, args, cur))
        cur += dt.timedelta(days=1)

    total_rows = sum(s["total_rows"] for s in all_stats)
    total_corrupt = sum(s["corrupt_rows"] for s in all_stats)
    print(f"[etl] ALL DONE | days={len(all_stats)} | total_rows={total_rows:,} | corrupt={total_corrupt}")

    if args.quality_out:
        with open(args.quality_out, "w", encoding="utf-8") as f:
            json.dump({"days": all_stats, "total_rows": total_rows, "total_corrupt": total_corrupt}, f, indent=2)

    spark.stop()


if __name__ == "__main__":
    main()
