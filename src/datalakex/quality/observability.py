"""PostgreSQL-backed operational observability for DataLakeX."""

from datetime import datetime, timezone
from typing import Any

from datalakex.storage.postgres import create_connection


_ALLOWED_PIPELINE_STATUSES = {
    "QUEUED",
    "RUNNING",
    "SUCCESS",
    "FAILED",
    "CANCELLED",
    "UNKNOWN",
}

_ALLOWED_TASK_STATUSES = {
    "RUNNING",
    "SUCCESS",
    "FAILED",
    "UP_FOR_RETRY",
    "SKIPPED",
    "UPSTREAM_FAILED",
    "UNKNOWN",
}


def _utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


def _timestamp(value: Any) -> datetime | None:
    """Normalize a datetime value to timezone-aware UTC."""
    if value is None:
        return None

    if not isinstance(value, datetime):
        return None

    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)

    return value.astimezone(timezone.utc)


def _duration_seconds(
    started_at: datetime | None,
    ended_at: datetime | None,
) -> float | None:
    """Calculate a non-negative duration in seconds."""
    if started_at is None or ended_at is None:
        return None

    return max(0.0, (ended_at - started_at).total_seconds())


def _error_summary(context: dict) -> str | None:
    """Extract a bounded error summary from Airflow callback context."""
    exception = context.get("exception")

    if exception is None:
        return None

    summary = f"{type(exception).__name__}: {exception}".strip()
    return summary[:4000] or None


def _pipeline_identity(context: dict) -> tuple[str, str]:
    """Extract the DAG and run identifiers from Airflow context."""
    dag_run = context.get("dag_run")
    task_instance = context.get("ti") or context.get("task_instance")

    dag_id = (
        getattr(dag_run, "dag_id", None)
        or getattr(task_instance, "dag_id", None)
    )
    run_id = (
        getattr(dag_run, "run_id", None)
        or getattr(task_instance, "run_id", None)
    )

    if not dag_id or not run_id:
        raise ValueError("Airflow context must contain dag_id and run_id")

    return str(dag_id), str(run_id)


def _ensure_pipeline_run(
    cursor,
    dag_id: str,
    run_id: str,
    started_at: datetime,
) -> None:
    """Create a RUNNING pipeline record if it does not already exist."""
    cursor.execute(
        """
        INSERT INTO ops.pipeline_runs (
            dag_id,
            run_id,
            status,
            started_at_utc
        )
        VALUES (%s, %s, 'RUNNING', %s)
        ON CONFLICT (dag_id, run_id) DO NOTHING
        """,
        (dag_id, run_id, started_at),
    )


def record_pipeline_event(context: dict, status: str) -> None:
    """Insert or update the operational record for an Airflow DAG run."""
    normalized_status = status.upper()

    if normalized_status not in _ALLOWED_PIPELINE_STATUSES:
        raise ValueError(f"Unsupported pipeline status: {status}")

    dag_id, run_id = _pipeline_identity(context)
    dag_run = context.get("dag_run")

    started_at = _timestamp(getattr(dag_run, "start_date", None))
    ended_at = _timestamp(getattr(dag_run, "end_date", None))

    if normalized_status == "RUNNING" and started_at is None:
        started_at = _utc_now()

    if normalized_status in {"SUCCESS", "FAILED", "CANCELLED"}:
        ended_at = ended_at or _utc_now()

    if started_at is None:
        started_at = ended_at or _utc_now()

    duration = _duration_seconds(started_at, ended_at)
    error_summary = _error_summary(context)

    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO ops.pipeline_runs (
                    dag_id,
                    run_id,
                    status,
                    started_at_utc,
                    ended_at_utc,
                    duration_seconds,
                    error_summary,
                    updated_at_utc
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (dag_id, run_id)
                DO UPDATE SET
                    status = EXCLUDED.status,
                    started_at_utc = COALESCE(
                        ops.pipeline_runs.started_at_utc,
                        EXCLUDED.started_at_utc
                    ),
                    ended_at_utc = COALESCE(
                        EXCLUDED.ended_at_utc,
                        ops.pipeline_runs.ended_at_utc
                    ),
                    duration_seconds = COALESCE(
                        EXCLUDED.duration_seconds,
                        ops.pipeline_runs.duration_seconds
                    ),
                    error_summary = COALESCE(
                        EXCLUDED.error_summary,
                        ops.pipeline_runs.error_summary
                    ),
                    updated_at_utc = CURRENT_TIMESTAMP
                """,
                (
                    dag_id,
                    run_id,
                    normalized_status,
                    started_at,
                    ended_at,
                    duration,
                    error_summary,
                ),
            )


def record_task_event(context: dict, status: str) -> None:
    """Insert or update one Airflow task-attempt record."""
    normalized_status = status.upper()

    if normalized_status not in _ALLOWED_TASK_STATUSES:
        raise ValueError(f"Unsupported task status: {status}")

    dag_id, run_id = _pipeline_identity(context)
    task_instance = context.get("ti") or context.get("task_instance")

    if task_instance is None:
        raise ValueError("Airflow context must contain a task instance")

    task_id = getattr(task_instance, "task_id", None)
    if not task_id:
        raise ValueError("Airflow task instance must contain task_id")

    map_index = int(getattr(task_instance, "map_index", -1))
    try_number = max(1, int(getattr(task_instance, "try_number", 1)))

    started_at = _timestamp(getattr(task_instance, "start_date", None))
    ended_at = _timestamp(getattr(task_instance, "end_date", None))

    if normalized_status == "RUNNING":
        started_at = started_at or _utc_now()

    if normalized_status != "RUNNING":
        ended_at = ended_at or _utc_now()

    duration = _duration_seconds(started_at, ended_at)
    error_summary = _error_summary(context)

    with create_connection() as connection:
        with connection.cursor() as cursor:
            _ensure_pipeline_run(
                cursor,
                dag_id,
                run_id,
                started_at or _utc_now(),
            )

            cursor.execute(
                """
                INSERT INTO ops.task_runs (
                    dag_id,
                    run_id,
                    task_id,
                    map_index,
                    try_number,
                    status,
                    started_at_utc,
                    ended_at_utc,
                    duration_seconds,
                    error_summary,
                    updated_at_utc
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    CURRENT_TIMESTAMP
                )
                ON CONFLICT (
                    dag_id, run_id, task_id, map_index, try_number
                )
                DO UPDATE SET
                    status = EXCLUDED.status,
                    started_at_utc = COALESCE(
                        ops.task_runs.started_at_utc,
                        EXCLUDED.started_at_utc
                    ),
                    ended_at_utc = COALESCE(
                        EXCLUDED.ended_at_utc,
                        ops.task_runs.ended_at_utc
                    ),
                    duration_seconds = COALESCE(
                        EXCLUDED.duration_seconds,
                        ops.task_runs.duration_seconds
                    ),
                    error_summary = COALESCE(
                        EXCLUDED.error_summary,
                        ops.task_runs.error_summary
                    ),
                    updated_at_utc = CURRENT_TIMESTAMP
                """,
                (
                    dag_id,
                    run_id,
                    str(task_id),
                    map_index,
                    try_number,
                    normalized_status,
                    started_at,
                    ended_at,
                    duration,
                    error_summary,
                ),
            )
