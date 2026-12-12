-- Analytics 4: Temporal activity distribution & fast-growing repositories

-- 4a. Hourly (UTC) and day-of-week activity distribution
SELECT
    day_of_week(event_date) AS dow_iso,
    event_hour,
    COUNT(*) AS total_events,
    approx_distinct(actor_id) AS active_actors
FROM iceberg.gharchive.events_core
GROUP BY day_of_week(event_date), event_hour
ORDER BY dow_iso, event_hour;

-- 4b. Repositories with unusually fast activity growth (second half vs first half of period)
WITH bounds AS (
    SELECT
        MIN(event_date) AS min_d,
        MAX(event_date) AS max_d,
        date_add('day', CAST(date_diff('day', MIN(event_date), MAX(event_date)) / 2 AS BIGINT), MIN(event_date)) AS mid_d
    FROM iceberg.gharchive.events_core
),
split_counts AS (
    SELECT
        e.repo_id,
        MAX(e.repo_name) AS repo_name,
        COUNT_IF(e.event_date <= b.mid_d) AS first_half_events,
        COUNT_IF(e.event_date > b.mid_d) AS second_half_events,
        approx_distinct(CASE WHEN e.event_date <= b.mid_d THEN e.actor_id END) AS first_half_actors,
        approx_distinct(CASE WHEN e.event_date > b.mid_d THEN e.actor_id END) AS second_half_actors
    FROM iceberg.gharchive.events_core e
    CROSS JOIN bounds b
    GROUP BY e.repo_id
),
scored AS (
    SELECT
        repo_id,
        repo_name,
        first_half_events,
        second_half_events,
        first_half_actors,
        second_half_actors,
        ROUND(CAST(second_half_events - first_half_events AS DOUBLE) / GREATEST(first_half_events, 1), 2) AS growth_ratio,
        (second_half_events - first_half_events) AS abs_delta
    FROM split_counts
    WHERE first_half_events >= 50 AND second_half_events >= 200 AND second_half_actors >= 20
)
SELECT
    repo_id,
    repo_name,
    first_half_events,
    second_half_events,
    first_half_actors,
    second_half_actors,
    growth_ratio,
    abs_delta
FROM scored
ORDER BY growth_ratio DESC, abs_delta DESC
LIMIT 25;
