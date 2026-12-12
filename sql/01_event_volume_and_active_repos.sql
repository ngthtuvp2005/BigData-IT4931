-- Analytics 1: Event volume by type and active repositories over time

-- 1a. Overall event distribution by type
SELECT
    event_type,
    COUNT(*) AS event_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_share,
    approx_distinct(repo_id) AS distinct_repos,
    approx_distinct(actor_id) AS distinct_actors
FROM iceberg.gharchive.events_core
GROUP BY event_type
ORDER BY event_count DESC;

-- 1b. Daily event volume and active repositories over time
SELECT
    event_date,
    COUNT(*) AS total_events,
    approx_distinct(repo_id) AS active_repos,
    approx_distinct(actor_id) AS active_contributors,
    approx_distinct(org_id) AS active_orgs
FROM iceberg.gharchive.events_core
GROUP BY event_date
ORDER BY event_date;
