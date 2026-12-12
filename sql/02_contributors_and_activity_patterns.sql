-- Analytics 2: Unique contributors, Push/Issue/PR/Fork patterns, and repo growth trajectories

-- 2a. Top repositories by unique contributors and Push/Issue/PR/Fork breakdown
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
LIMIT 25;

-- 2b. Daily growth trajectory of top 10 most active repositories
WITH top_repos AS (
    SELECT repo_id
    FROM iceberg.gharchive.events_core
    GROUP BY repo_id
    ORDER BY approx_distinct(actor_id) DESC
    LIMIT 10
)
SELECT
    e.event_date,
    MAX(e.repo_name) AS repo_name,
    COUNT(*) AS daily_events,
    approx_distinct(e.actor_id) AS daily_contributors,
    SUM(COUNT(*)) OVER (PARTITION BY e.repo_id ORDER BY e.event_date) AS cumulative_events
FROM iceberg.gharchive.events_core e
JOIN top_repos t ON e.repo_id = t.repo_id
GROUP BY e.repo_id, e.event_date
ORDER BY repo_name, e.event_date;
