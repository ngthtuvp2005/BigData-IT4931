"""Create the 7 Gold Iceberg tables used by the Apache Superset dashboard.

By default, the 3 lightweight aggregate tables are computed live on Trino from
iceberg.gharchive.events_core, while the 4 heavy repo-level ranking tables are
loaded from sql/results/*.csv (produced by sql/run_analytics.py) to stay within
16 GB host RAM. Pass --live-all (or omit sql/results/) to compute all 7 tables
directly via Trino CTAS.
"""

from __future__ import annotations

import argparse
import csv
import os
import time

import requests


def run_trino(base_url: str, sql: str, user: str = "bigdata") -> None:
    headers = {"X-Trino-User": user, "X-Trino-Catalog": "iceberg", "X-Trino-Schema": "gharchive"}
    resp = requests.post(f"{base_url}/v1/statement", data=sql.encode("utf-8"), headers=headers, timeout=60)
    resp.raise_for_status()
    payload = resp.json()
    while "nextUri" in payload:
        if "error" in payload:
            raise RuntimeError(f"Trino error: {payload['error'].get('message')}")
        time.sleep(0.25)
        r = requests.get(payload["nextUri"], headers=headers, timeout=60)
        r.raise_for_status()
        payload = r.json()
    if "error" in payload:
        raise RuntimeError(f"Trino error: {payload['error'].get('message')}")


def sql_str(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


def load_csv_table(base_url: str, table_name: str, ddl_cols: str, csv_path: str, col_types: list[str], limit: int | None = None) -> None:
    run_trino(base_url, f"DROP TABLE IF EXISTS iceberg.gharchive.{table_name}")
    run_trino(base_url, f"CREATE TABLE iceberg.gharchive.{table_name} ({ddl_cols})")
    with open(csv_path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if limit:
        rows = rows[:limit]
    if not rows:
        return
    cols = list(rows[0].keys())
    tuples = []
    for row in rows:
        vals = []
        for col, typ in zip(cols, col_types):
            v = row[col]
            if v == "" or v is None:
                vals.append("NULL")
            elif typ == "str":
                vals.append(sql_str(v))
            elif typ == "date":
                vals.append(f"DATE {sql_str(v)}")
            else:
                vals.append(str(v))
        tuples.append("(" + ", ".join(vals) + ")")
    for i in range(0, len(tuples), 50):
        run_trino(base_url, f"INSERT INTO iceberg.gharchive.{table_name} VALUES\n" + ",\n".join(tuples[i : i + 50]))
    print(f"[gold] Created iceberg.gharchive.{table_name} from CSV ({len(rows)} rows)", flush=True)


HEAVY_CTAS = {
    "gold_top_repos_activity": """
        CREATE TABLE iceberg.gharchive.gold_top_repos_activity AS
        SELECT
            repo_id,
            MAX(repo_name) AS repo_name,
            COUNT(*) AS total_events,
            approx_distinct(actor_id) AS unique_contributors,
            COUNT_IF(event_type = 'PushEvent') AS push_events,
            COUNT_IF(event_type = 'PullRequestEvent') AS pr_events,
            COUNT_IF(event_type = 'IssuesEvent') AS issue_events,
            COUNT_IF(event_type = 'ForkEvent') AS fork_events,
            COUNT_IF(event_type = 'WatchEvent') AS watch_events
        FROM iceberg.gharchive.events_core
        GROUP BY repo_id
        HAVING approx_distinct(actor_id) >= 50
        ORDER BY unique_contributors DESC
        LIMIT 20
    """,
    "gold_issue_pr_metrics": """
        CREATE TABLE iceberg.gharchive.gold_issue_pr_metrics AS
        WITH pr_stats AS (
            SELECT repo_id, MAX(repo_name) AS repo_name,
                   COUNT_IF(action = 'opened') AS prs_opened,
                   COUNT_IF(action = 'closed' AND merged = true) AS prs_merged
            FROM iceberg.gharchive.pr_events GROUP BY repo_id
        ),
        issue_stats AS (
            SELECT repo_id,
                   COUNT_IF(action = 'opened') AS issues_opened,
                   COUNT_IF(action = 'closed') AS issues_closed
            FROM iceberg.gharchive.issue_events GROUP BY repo_id
        )
        SELECT p.repo_id, p.repo_name, i.issues_opened, i.issues_closed, p.prs_opened, p.prs_merged,
               ROUND(CAST(p.prs_opened AS DOUBLE) / NULLIF(i.issues_opened, 0), 2) AS pr_to_issue_ratio,
               ROUND(100.0 * p.prs_merged / NULLIF(p.prs_opened, 0), 2) AS pr_merge_rate_pct
        FROM pr_stats p JOIN issue_stats i ON p.repo_id = i.repo_id
        WHERE i.issues_opened >= 20 AND p.prs_opened >= 20
        ORDER BY (i.issues_opened + p.prs_opened) DESC
        LIMIT 25
    """,
    "gold_fast_growing_repos": """
        CREATE TABLE iceberg.gharchive.gold_fast_growing_repos AS
        WITH bounds AS (
            SELECT MIN(event_date) AS min_d, MAX(event_date) AS max_d,
                   date_add('day', CAST(date_diff('day', MIN(event_date), MAX(event_date)) / 2 AS BIGINT), MIN(event_date)) AS mid_d
            FROM iceberg.gharchive.events_core
        ),
        half_days AS (
            SELECT min_d, mid_d, max_d,
                   CAST(date_diff('day', min_d, mid_d) + 1 AS DOUBLE) AS first_half_days,
                   CAST(date_diff('day', mid_d, max_d) AS DOUBLE) AS second_half_days
            FROM bounds
        ),
        split_counts AS (
            SELECT e.repo_id, MAX(e.repo_name) AS repo_name,
                   COUNT_IF(e.event_date <= h.mid_d) AS first_half_events,
                   COUNT_IF(e.event_date > h.mid_d) AS second_half_events,
                   ROUND(CAST(COUNT_IF(e.event_date <= h.mid_d) AS DOUBLE) / MAX(h.first_half_days), 2) AS first_half_avg_daily,
                   ROUND(CAST(COUNT_IF(e.event_date > h.mid_d) AS DOUBLE) / MAX(h.second_half_days), 2) AS second_half_avg_daily,
                   approx_distinct(CASE WHEN e.event_date <= h.mid_d THEN e.actor_id END) AS first_half_actors,
                   approx_distinct(CASE WHEN e.event_date > h.mid_d THEN e.actor_id END) AS second_half_actors
            FROM iceberg.gharchive.events_core e CROSS JOIN half_days h
            GROUP BY e.repo_id
        )
        SELECT repo_id, repo_name, first_half_events, second_half_events,
               first_half_avg_daily, second_half_avg_daily, first_half_actors, second_half_actors,
               ROUND((second_half_avg_daily - first_half_avg_daily) / GREATEST(first_half_avg_daily, 0.01), 2) AS growth_ratio,
               ROUND(second_half_avg_daily - first_half_avg_daily, 2) AS daily_delta
        FROM split_counts
        WHERE first_half_events >= 50 AND second_half_events >= 200 AND second_half_actors >= 20
        ORDER BY growth_ratio DESC, daily_delta DESC
        LIMIT 20
    """,
    "gold_chi_ranking": """
        CREATE TABLE iceberg.gharchive.gold_chi_ranking AS
        WITH actor_counts AS (
            SELECT repo_id, MAX(repo_name) AS repo_name, actor_id,
                   COUNT(*) AS actor_events,
                   COUNT_IF(event_type = 'PushEvent') AS actor_push_events,
                   COUNT_IF(event_type = 'PullRequestEvent') AS actor_pr_events,
                   COUNT_IF(event_type IN (
                       'PullRequestEvent', 'IssuesEvent', 'IssueCommentEvent',
                       'PullRequestReviewEvent', 'PullRequestReviewCommentEvent'
                   )) AS actor_collab_events
            FROM iceberg.gharchive.events_core
            WHERE event_type NOT IN ('WatchEvent', 'ForkEvent')
            GROUP BY repo_id, actor_id
        ),
        repo_agg AS (
            SELECT repo_id, MAX(repo_name) AS repo_name, COUNT(*) AS active_contributors,
                   SUM(actor_events) AS total_events, SUM(actor_push_events) AS push_events,
                   SUM(actor_pr_events) AS pr_events, SUM(actor_collab_events) AS collab_events,
                   MAX(actor_events) AS top1_actor_events
            FROM actor_counts
            GROUP BY repo_id
            HAVING COUNT(*) >= 30 AND SUM(actor_events) >= 150
               AND SUM(actor_push_events) >= 10 AND SUM(actor_pr_events) >= 10
        )
        SELECT repo_id, repo_name, active_contributors, total_events, push_events, pr_events,
               ROUND(1.0 - CAST(top1_actor_events AS DOUBLE) / total_events, 4) AS decentralization_score,
               ROUND(CAST(collab_events AS DOUBLE) / total_events, 4) AS collab_ratio,
               ROUND(
                   LN(1.0 + active_contributors)
                   * (1.0 - CAST(top1_actor_events AS DOUBLE) / total_events)
                   * (1.0 + 2.0 * CAST(collab_events AS DOUBLE) / total_events), 4
               ) AS chi_score
        FROM repo_agg
        ORDER BY chi_score DESC
        LIMIT 20
    """,
}


def main() -> None:
    p = argparse.ArgumentParser(description="Build 7 Gold Iceberg tables in Trino for Superset dashboard")
    p.add_argument("--trino-url", default="http://localhost:8082")
    p.add_argument("--results-dir", default="sql/results")
    p.add_argument("--live-all", action="store_true", help="Compute all 7 tables directly via Trino CTAS instead of loading CSVs")
    args = p.parse_args()

    live_tables = [
        (
            "gold_event_volume",
            """
            CREATE TABLE iceberg.gharchive.gold_event_volume AS
            SELECT
                event_type,
                COUNT(*) AS event_count,
                ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_share,
                approx_distinct(repo_id) AS distinct_repos,
                approx_distinct(actor_id) AS distinct_actors
            FROM iceberg.gharchive.events_core
            GROUP BY event_type
            """,
        ),
        (
            "gold_daily_activity",
            """
            CREATE TABLE iceberg.gharchive.gold_daily_activity AS
            SELECT
                event_date,
                COUNT(*) AS total_events,
                approx_distinct(repo_id) AS active_repos,
                approx_distinct(actor_id) AS active_contributors,
                approx_distinct(org_id) AS active_orgs
            FROM iceberg.gharchive.events_core
            GROUP BY event_date
            """,
        ),
        (
            "gold_temporal_heatmap",
            """
            CREATE TABLE iceberg.gharchive.gold_temporal_heatmap AS
            SELECT
                CASE day_of_week(event_date)
                    WHEN 1 THEN '1-Mon'
                    WHEN 2 THEN '2-Tue'
                    WHEN 3 THEN '3-Wed'
                    WHEN 4 THEN '4-Thu'
                    WHEN 5 THEN '5-Fri'
                    WHEN 6 THEN '6-Sat'
                    WHEN 7 THEN '7-Sun'
                END AS day_name,
                LPAD(CAST(event_hour AS VARCHAR), 2, '0') AS utc_hour,
                COUNT(DISTINCT event_date) AS days_count,
                COUNT(*) AS total_events,
                ROUND(CAST(COUNT(*) AS DOUBLE) / COUNT(DISTINCT event_date), 1) AS avg_events_per_day
            FROM iceberg.gharchive.events_core
            GROUP BY day_of_week(event_date), event_hour
            """,
        ),
    ]
    for tbl, sql in live_tables:
        run_trino(args.trino_url, f"DROP TABLE IF EXISTS iceberg.gharchive.{tbl}")
        run_trino(args.trino_url, sql)
        print(f"[gold] Created iceberg.gharchive.{tbl} (computed live from events_core)", flush=True)

    heavy_specs = [
        (
            "gold_top_repos_activity",
            "repo_id BIGINT, repo_name VARCHAR, total_events BIGINT, unique_contributors BIGINT, push_events BIGINT, pr_events BIGINT, issue_events BIGINT, fork_events BIGINT, watch_events BIGINT",
            "02_contributors_and_activity_patterns_q1.csv",
            ["num", "str", "num", "num", "num", "num", "num", "num", "num"],
            20,
        ),
        (
            "gold_issue_pr_metrics",
            "repo_id BIGINT, repo_name VARCHAR, issues_opened BIGINT, issues_closed BIGINT, prs_opened BIGINT, prs_merged BIGINT, pr_to_issue_ratio DOUBLE, pr_merge_rate_pct DOUBLE",
            "03_contributor_concentration_and_issue_pr_q2.csv",
            ["num", "str", "num", "num", "num", "num", "num", "num"],
            25,
        ),
        (
            "gold_fast_growing_repos",
            "repo_id BIGINT, repo_name VARCHAR, first_half_events BIGINT, second_half_events BIGINT, first_half_avg_daily DOUBLE, second_half_avg_daily DOUBLE, first_half_actors BIGINT, second_half_actors BIGINT, growth_ratio DOUBLE, daily_delta DOUBLE",
            "04_temporal_and_fast_growing_repos_q2.csv",
            ["num", "str", "num", "num", "num", "num", "num", "num", "num", "num"],
            20,
        ),
        (
            "gold_chi_ranking",
            "repo_id BIGINT, repo_name VARCHAR, active_contributors BIGINT, total_events BIGINT, push_events BIGINT, pr_events BIGINT, decentralization_score DOUBLE, collab_ratio DOUBLE, chi_score DOUBLE",
            "05_community_health_index_q1.csv",
            ["num", "str", "num", "num", "num", "num", "num", "num", "num"],
            20,
        ),
    ]
    for tbl, ddl, csv_name, col_types, limit in heavy_specs:
        csv_path = os.path.join(args.results_dir, csv_name)
        if not args.live_all and os.path.exists(csv_path) and os.path.getsize(csv_path) > 0:
            load_csv_table(args.trino_url, tbl, ddl, csv_path, col_types, limit=limit)
        else:
            run_trino(args.trino_url, f"DROP TABLE IF EXISTS iceberg.gharchive.{tbl}")
            run_trino(args.trino_url, HEAVY_CTAS[tbl])
            print(f"[gold] Created iceberg.gharchive.{tbl} (computed live via Trino CTAS)", flush=True)

    print("[gold] All 7 Gold Iceberg tables created successfully.")


if __name__ == "__main__":
    main()
