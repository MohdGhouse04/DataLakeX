-- DataLakeX: operational monitoring views

BEGIN;

-- 1. Pipeline-level execution summary.
CREATE OR REPLACE VIEW ops.vw_pipeline_run_summary AS
WITH task_metrics AS (
    SELECT
        dag_id,
        run_id,
        COUNT(DISTINCT task_id) AS task_count,
        COUNT(*) AS task_attempt_count,
        COUNT(*) FILTER (
            WHERE status = 'SUCCESS'
        ) AS successful_attempt_count,
        COUNT(*) FILTER (
            WHERE status = 'FAILED'
        ) AS failed_attempt_count,
        COUNT(*) FILTER (
            WHERE status = 'UP_FOR_RETRY'
        ) AS retry_event_count,
        COUNT(*) FILTER (
            WHERE status = 'SKIPPED'
        ) AS skipped_attempt_count,
        COUNT(*) FILTER (
            WHERE status = 'UPSTREAM_FAILED'
        ) AS upstream_failed_attempt_count
    FROM ops.task_runs
    GROUP BY dag_id, run_id
)
SELECT
    p.dag_id,
    p.run_id,
    p.status AS pipeline_status,
    p.started_at_utc,
    p.ended_at_utc,
    p.duration_seconds,
    COALESCE(t.task_count, 0) AS task_count,
    COALESCE(t.task_attempt_count, 0) AS task_attempt_count,
    COALESCE(t.successful_attempt_count, 0)
        AS successful_attempt_count,
    COALESCE(t.failed_attempt_count, 0)
        AS failed_attempt_count,
    COALESCE(t.retry_event_count, 0)
        AS retry_event_count,
    COALESCE(t.skipped_attempt_count, 0)
        AS skipped_attempt_count,
    COALESCE(t.upstream_failed_attempt_count, 0)
        AS upstream_failed_attempt_count,
    p.error_summary,
    p.created_at_utc,
    p.updated_at_utc
FROM ops.pipeline_runs p
LEFT JOIN task_metrics t
    ON p.dag_id = t.dag_id
    AND p.run_id = t.run_id;


-- 2. One summary row per logical task within a pipeline run.
CREATE OR REPLACE VIEW ops.vw_task_attempt_summary AS
SELECT
    dag_id,
    run_id,
    task_id,
    map_index,
    COUNT(*) AS attempt_count,
    GREATEST(COUNT(*) - 1, 0) AS retry_count,
    COUNT(*) FILTER (
        WHERE status = 'SUCCESS'
    ) AS successful_attempt_count,
    COUNT(*) FILTER (
        WHERE status = 'FAILED'
    ) AS failed_attempt_count,
    COUNT(*) FILTER (
        WHERE status = 'UP_FOR_RETRY'
    ) AS retry_event_count,
    (ARRAY_AGG(status ORDER BY try_number DESC))[1]
        AS latest_attempt_status,
    MAX(try_number) AS latest_try_number,
    MIN(started_at_utc) AS first_started_at_utc,
    MAX(ended_at_utc) AS latest_ended_at_utc,
    SUM(duration_seconds) AS total_attempt_duration_seconds,
    ROUND(AVG(duration_seconds), 3) AS average_attempt_duration_seconds
FROM ops.task_runs
GROUP BY
    dag_id,
    run_id,
    task_id,
    map_index;


-- 3. Detailed attempt history with its parent pipeline status.
CREATE OR REPLACE VIEW ops.vw_task_run_history AS
SELECT
    t.dag_id,
    t.run_id,
    p.status AS pipeline_status,
    t.task_id,
    t.map_index,
    t.try_number,
    t.status AS task_status,
    t.started_at_utc,
    t.ended_at_utc,
    t.duration_seconds,
    t.error_summary,
    t.created_at_utc,
    t.updated_at_utc
FROM ops.task_runs t
JOIN ops.pipeline_runs p
    ON t.dag_id = p.dag_id
    AND t.run_id = p.run_id;


-- Application role can read monitoring views.
GRANT SELECT ON
    ops.vw_pipeline_run_summary,
    ops.vw_task_attempt_summary,
    ops.vw_task_run_history
TO datalakex_app;

COMMIT;
