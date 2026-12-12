-- Community Health Index (CHI)
-- CHI = LN(1 + active_contributors) * (1 - top1_share) * (1 + 2 * collab_ratio)
-- Excludes WatchEvent and ForkEvent upfront so active_contributors and total_events
-- reflect code/engineering participation rather than passive stars or bot-forks.

WITH actor_counts AS (
    SELECT
        repo_id,
        MAX(repo_name) AS repo_name,
        actor_id,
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
    SELECT
        repo_id,
        MAX(repo_name) AS repo_name,
        COUNT(*) AS active_contributors,
        SUM(actor_events) AS total_events,
        SUM(actor_push_events) AS push_events,
        SUM(actor_pr_events) AS pr_events,
        SUM(actor_collab_events) AS collab_events,
        MAX(actor_events) AS top1_actor_events
    FROM actor_counts
    GROUP BY repo_id
    HAVING COUNT(*) >= 30
       AND SUM(actor_events) >= 150
       AND SUM(actor_push_events) >= 10
       AND SUM(actor_pr_events) >= 10
)
SELECT
    repo_id,
    repo_name,
    active_contributors,
    total_events,
    push_events,
    pr_events,
    ROUND(1.0 - CAST(top1_actor_events AS DOUBLE) / total_events, 4) AS decentralization_score,
    ROUND(CAST(collab_events AS DOUBLE) / total_events, 4) AS collab_ratio,
    ROUND(
        LN(1.0 + active_contributors)
        * (1.0 - CAST(top1_actor_events AS DOUBLE) / total_events)
        * (1.0 + 2.0 * CAST(collab_events AS DOUBLE) / total_events),
        4
    ) AS chi_score
FROM repo_agg
ORDER BY chi_score DESC
LIMIT 30;
