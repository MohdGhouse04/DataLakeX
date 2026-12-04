-- DataLakeX: operational observability schema

BEGIN;

CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION datalakex;

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    status VARCHAR(30) NOT NULL,
    started_at_utc TIMESTAMPTZ,
    ended_at_utc TIMESTAMPTZ,
    duration_seconds NUMERIC(12, 3),
    error_summary TEXT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dag_id, run_id),
    CONSTRAINT chk_pipeline_run_status
        CHECK (status IN (
            'QUEUED', 'RUNNING', 'SUCCESS', 'FAILED',
            'CANCELLED', 'UNKNOWN'
        )),
    CONSTRAINT chk_pipeline_run_duration
        CHECK (duration_seconds IS NULL OR duration_seconds >= 0)
);

CREATE TABLE IF NOT EXISTS ops.task_runs (
    dag_id VARCHAR(250) NOT NULL,
    run_id VARCHAR(250) NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    map_index INTEGER NOT NULL DEFAULT -1,
    try_number INTEGER NOT NULL,
    status VARCHAR(30) NOT NULL,
    started_at_utc TIMESTAMPTZ,
    ended_at_utc TIMESTAMPTZ,
    duration_seconds NUMERIC(12, 3),
    error_summary TEXT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dag_id, run_id, task_id, map_index, try_number),
    CONSTRAINT fk_task_run_pipeline
        FOREIGN KEY (dag_id, run_id)
        REFERENCES ops.pipeline_runs (dag_id, run_id)
        ON DELETE CASCADE,
    CONSTRAINT chk_task_run_status
        CHECK (status IN (
            'RUNNING', 'SUCCESS', 'FAILED', 'UP_FOR_RETRY',
            'SKIPPED', 'UPSTREAM_FAILED', 'UNKNOWN'
        )),
    CONSTRAINT chk_task_run_duration
        CHECK (duration_seconds IS NULL OR duration_seconds >= 0),
    CONSTRAINT chk_task_run_try_number
        CHECK (try_number >= 1)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status_started
    ON ops.pipeline_runs (status, started_at_utc DESC);

CREATE INDEX IF NOT EXISTS idx_task_runs_dag_run_status
    ON ops.task_runs (dag_id, run_id, status);

CREATE INDEX IF NOT EXISTS idx_task_runs_started
    ON ops.task_runs (started_at_utc DESC);

GRANT USAGE ON SCHEMA ops TO datalakex_app;

GRANT SELECT, INSERT, UPDATE
ON ALL TABLES IN SCHEMA ops
TO datalakex_app;

ALTER DEFAULT PRIVILEGES
FOR ROLE datalakex
IN SCHEMA ops
GRANT SELECT, INSERT, UPDATE ON TABLES TO datalakex_app;

COMMIT;
