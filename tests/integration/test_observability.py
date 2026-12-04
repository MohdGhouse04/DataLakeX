"""Integration tests for DataLakeX operational observability."""

import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from dotenv import dotenv_values

from datalakex.quality.observability import (
    record_pipeline_event,
    record_task_event,
)
from datalakex.storage.postgres import create_connection


pytestmark = pytest.mark.skipif(
    os.getenv("DATALAKEX_RUN_INTEGRATION") != "1",
    reason="Set DATALAKEX_RUN_INTEGRATION=1 to run database integration tests.",
)


@pytest.fixture
def test_database(monkeypatch):
    """Configure the application connection for the isolated test database."""

    env = dotenv_values(".env")
    password = os.getenv("POSTGRES_APP_PASSWORD") or env.get(
        "POSTGRES_APP_PASSWORD"
    )

    if not password:
        pytest.fail("POSTGRES_APP_PASSWORD is missing from .env")

    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "datalakex_test")
    monkeypatch.setenv("POSTGRES_USER", "datalakex_app")
    monkeypatch.setenv("POSTGRES_APP_PASSWORD", password)

    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT current_user, current_database()")
            assert cursor.fetchone() == ("datalakex_app", "datalakex_test")


def _make_context(
    dag_id: str,
    run_id: str,
    task_id: str = "warehouse_loading",
    try_number: int = 1,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    exception: Exception | None = None,
) -> dict:
    """Build a minimal Airflow-compatible callback context."""

    dag_run = SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        start_date=start_date,
        end_date=end_date,
    )

    task_instance = SimpleNamespace(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=-1,
        try_number=try_number,
        start_date=start_date,
        end_date=end_date,
    )

    return {
        "dag_run": dag_run,
        "ti": task_instance,
        "exception": exception,
    }


def _new_identity() -> tuple[str, str]:
    return "observability_test", str(uuid.uuid4())


def _fetch_pipeline(dag_id: str, run_id: str) -> tuple:
    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, started_at_utc, ended_at_utc,
                       duration_seconds, error_summary
                FROM ops.pipeline_runs
                WHERE dag_id = %s AND run_id = %s
                """,
                (dag_id, run_id),
            )
            result = cursor.fetchone()

    assert result is not None
    return result


def _fetch_tasks(dag_id: str, run_id: str) -> list[tuple]:
    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT task_id, try_number, status,
                       started_at_utc, ended_at_utc,
                       duration_seconds, error_summary
                FROM ops.task_runs
                WHERE dag_id = %s AND run_id = %s
                ORDER BY task_id, try_number
                """,
                (dag_id, run_id),
            )
            return cursor.fetchall()


def test_pipeline_run_is_created_and_updated(test_database):
    """Pipeline status updates should preserve its original start time."""

    dag_id, run_id = _new_identity()
    started_at = datetime.now(timezone.utc)
    ended_at = started_at + timedelta(seconds=12)

    start_context = _make_context(
        dag_id,
        run_id,
        start_date=started_at,
    )
    record_pipeline_event(start_context, "RUNNING")

    success_context = _make_context(
        dag_id,
        run_id,
        start_date=started_at,
        end_date=ended_at,
    )
    record_pipeline_event(success_context, "SUCCESS")

    status, stored_start, stored_end, duration, error = _fetch_pipeline(
        dag_id,
        run_id,
    )

    assert status == "SUCCESS"
    assert stored_start == started_at
    assert stored_end == ended_at
    assert float(duration) == pytest.approx(12.0)
    assert error is None


def test_task_attempts_preserve_failure_and_successful_retry(test_database):
    """A failed attempt and its successful retry must both be retained."""

    dag_id, run_id = _new_identity()
    started_at = datetime.now(timezone.utc)
    first_end = started_at + timedelta(seconds=3)
    second_start = first_end + timedelta(seconds=1)
    second_end = second_start + timedelta(seconds=5)

    failed_context = _make_context(
        dag_id,
        run_id,
        try_number=1,
        start_date=started_at,
        end_date=first_end,
        exception=RuntimeError("Intentional integration-test failure"),
    )
    record_task_event(failed_context, "FAILED")

    retry_context = _make_context(
        dag_id,
        run_id,
        try_number=2,
        start_date=second_start,
        end_date=second_end,
    )
    record_task_event(retry_context, "SUCCESS")

    rows = _fetch_tasks(dag_id, run_id)

    assert len(rows) == 2

    first_attempt, second_attempt = rows

    assert first_attempt[1] == 1
    assert first_attempt[2] == "FAILED"
    assert "Intentional integration-test failure" in first_attempt[6]
    assert float(first_attempt[5]) == pytest.approx(3.0)

    assert second_attempt[1] == 2
    assert second_attempt[2] == "SUCCESS"
    assert float(second_attempt[5]) == pytest.approx(5.0)


def test_repeated_task_event_is_idempotent(test_database):
    """Updating the same attempt must not create duplicate rows."""

    dag_id, run_id = _new_identity()
    started_at = datetime.now(timezone.utc)
    ended_at = started_at + timedelta(seconds=4)

    context = _make_context(
        dag_id,
        run_id,
        task_id="silver_transformation",
        try_number=1,
        start_date=started_at,
        end_date=ended_at,
    )

    record_task_event(context, "RUNNING")
    record_task_event(context, "SUCCESS")
    record_task_event(context, "SUCCESS")

    rows = _fetch_tasks(dag_id, run_id)

    assert len(rows) == 1
    assert rows[0][0] == "silver_transformation"
    assert rows[0][1] == 1
    assert rows[0][2] == "SUCCESS"
    assert float(rows[0][5]) == pytest.approx(4.0)


def test_unsupported_status_is_rejected_before_database_write(test_database):
    """Invalid status values must not be persisted."""

    dag_id, run_id = _new_identity()
    context = _make_context(dag_id, run_id)

    with pytest.raises(ValueError, match="Unsupported task status"):
        record_task_event(context, "NOT_A_REAL_STATUS")

    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM ops.pipeline_runs
                WHERE dag_id = %s AND run_id = %s
                """,
                (dag_id, run_id),
            )
            assert cursor.fetchone()[0] == 0
