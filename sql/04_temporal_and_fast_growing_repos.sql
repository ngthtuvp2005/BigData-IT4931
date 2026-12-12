-- Analytics 4: Temporal activity distribution & fast-growing repositories

-- 4a. Hourly (UTC) and day-of-week activity distribution normalized per day
SELECT
    day_of_week(event_date) AS dow_iso,
    event_hour,
    COUNT(DISTINCT event_date) AS days_count,
    COUNT(*) AS total_events,
    ROUND(CAST(COUNT(*) AS DOUBLE) / COUNT(DISTINCT event_date), 1) AS avg_events_per_day,
    ROUND(CAST(approx_distinct(actor_id) AS DOUBLE) / COUNT(DISTINCT event_date), 1) AS avg_actors_per_day
FROM iceberg.gharchive.events_core
GROUP BY day_of_week(event_date), event_hour
ORDER BY dow_iso, event_hour;

-- 4b. Repositories with unusually fast activity growth (daily average: second half vs first half)
WITH bounds AS (
    SELECT
        MIN(event_date) AS min_d,
        MAX(event_date) AS max_d,
        date_add('day', CAST(date_diff('day', MIN(event_date), MAX(event_date)) / 2 AS BIGINT), MIN(event_date)) AS mid_d
    FROM iceberg.gharchive.events_core
),
half_days AS (
    SELECT
        min_d,
        mid_d,
        max_d,
        CAST(date_diff('day', min_d, mid_d) + 1 AS DOUBLE) AS first_half_days,
        CAST(date_diff('day', mid_d, max_d) AS DOUBLE) AS second_half_days
    FROM bounds
),
split_counts AS (
    SELECT
        e.repo_id,
        MAX(e.repo_name) AS repo_name,
        COUNT_IF(e.event_date <= h.mid_d) AS first_half_events,
        COUNT_IF(e.event_date > h.mid_d) AS second_half_events,
        ROUND(CAST(COUNT_IF(e.event_date <= h.mid_d) AS DOUBLE) / MAX(h.first_half_days), 2) AS first_half_avg_daily,
        ROUND(CAST(COUNT_IF(e.event_date > h.mid_d) AS DOUBLE) / MAX(h.second_half_days), 2) AS second_half_avg_daily,
        approx_distinct(CASE WHEN e.event_date <= h.mid_d THEN e.actor_id END) AS first_half_actors,
        approx_distinct(CASE WHEN e.event_date > h.mid_d THEN e.actor_id END) AS second_half_actors
    FROM iceberg.gharchive.events_core e
    CROSS JOIN half_days h
    GROUP BY e.repo_id
),
scored AS (
    SELECT
        repo_id,
        repo_name,
        first_half_events,
        second_half_events,
        first_half_avg_daily,
        second_half_avg_daily,
        first_half_actors,
        second_half_actors,
        ROUND((second_half_avg_daily - first_half_avg_daily) / GREATEST(first_half_avg_daily, 0.01), 2) AS growth_ratio,
        ROUND(second_half_avg_daily - first_half_avg_daily, 2) AS daily_delta
    FROM split_counts
    WHERE first_half_events >= 50 AND second_half_events >= 200 AND second_half_actors >= 20
)
SELECT
    repo_id,
    repo_name,
    first_half_events,
    second_half_events,
    first_half_avg_daily,
    second_half_avg_daily,
    first_half_actors,
    second_half_actors,
    growth_ratio,
    daily_delta
FROM scored
ORDER BY growth_ratio DESC, daily_delta DESC
LIMIT 25;
