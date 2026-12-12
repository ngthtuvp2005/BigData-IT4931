-- Analytics 3: Contributor concentration and Issue-to-Pull-Request relationships

-- 3a. Contributor concentration per active repo (Top-1 and Top-10% contributor share)
WITH actor_repo AS (
    SELECT
        repo_id,
        MAX(repo_name) AS repo_name,
        actor_id,
        COUNT(*) AS actor_events
    FROM iceberg.gharchive.events_core
    GROUP BY repo_id, actor_id
),
ranked AS (
    SELECT
        repo_id,
        repo_name,
        actor_id,
        actor_events,
        SUM(actor_events) OVER (PARTITION BY repo_id) AS repo_total_events,
        COUNT(*) OVER (PARTITION BY repo_id) AS repo_contributors,
        ROW_NUMBER() OVER (PARTITION BY repo_id ORDER BY actor_events DESC) AS rn
    FROM actor_repo
)
SELECT
    repo_id,
    MAX(repo_name) AS repo_name,
    MAX(repo_contributors) AS unique_contributors,
    MAX(repo_total_events) AS total_events,
    ROUND(100.0 * MAX(CASE WHEN rn = 1 THEN actor_events ELSE 0 END) / MAX(repo_total_events), 2) AS top1_share_pct,
    ROUND(100.0 * SUM(CASE WHEN rn <= GREATEST(1, CAST(CEIL(repo_contributors * 0.1) AS BIGINT)) THEN actor_events ELSE 0 END) / MAX(repo_total_events), 2) AS top10pct_share_pct
FROM ranked
WHERE repo_contributors >= 30
GROUP BY repo_id
ORDER BY total_events DESC
LIMIT 30;

-- 3b. Issue-to-Pull-Request relationship & PR merge rate (joins curated pr_events and issue_events)
WITH pr_stats AS (
    SELECT
        repo_id,
        MAX(repo_name) AS repo_name,
        COUNT_IF(action = 'opened') AS prs_opened,
        COUNT_IF(action = 'closed' AND merged = true) AS prs_merged,
        COUNT(*) AS total_pr_events
    FROM iceberg.gharchive.pr_events
    GROUP BY repo_id
),
issue_stats AS (
    SELECT
        repo_id,
        COUNT_IF(action = 'opened') AS issues_opened,
        COUNT_IF(action = 'closed') AS issues_closed,
        COUNT(*) AS total_issue_events
    FROM iceberg.gharchive.issue_events
    GROUP BY repo_id
)
SELECT
    p.repo_id,
    p.repo_name,
    i.issues_opened,
    i.issues_closed,
    p.prs_opened,
    p.prs_merged,
    ROUND(CAST(p.prs_opened AS DOUBLE) / NULLIF(i.issues_opened, 0), 2) AS pr_to_issue_ratio,
    ROUND(100.0 * p.prs_merged / NULLIF(p.prs_opened, 0), 2) AS pr_merge_rate_pct
FROM pr_stats p
JOIN issue_stats i ON p.repo_id = i.repo_id
WHERE i.issues_opened >= 20 AND p.prs_opened >= 20
ORDER BY (i.issues_opened + p.prs_opened) DESC
LIMIT 30;
