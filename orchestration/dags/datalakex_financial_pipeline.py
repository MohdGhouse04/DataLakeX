"""Airflow orchestration for the DataLakeX financial data pipeline."""

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import dag, task


logger = logging.getLogger(__name__)

DATA_ROOT = Path("/opt/airflow/datalakex/data")

SOURCE_CSV = (
    DATA_ROOT
    / "raw/paysim/PS_20174392719_1491204439457_log.csv"
)

BRONZE_ROOT = DATA_ROOT / "processed/bronze/paysim"
SILVER_ROOT = DATA_ROOT / "processed/silver/paysim"
FEEDS_ROOT = DATA_ROOT / "processed/synthetic_feeds"
GOLD_ROOT = DATA_ROOT / "processed/gold/reconciliation"
ANALYTICS_ROOT = DATA_ROOT / "processed/analytics/reconciliation"


def _safe_record_task_event(context: dict, status: str) -> None:
    """Record task events without interrupting business execution."""
    try:
        from datalakex.quality.observability import record_task_event
        record_task_event(context, status)
    except Exception:
        logger.exception("Task observability failed: status=%s", status)


def _safe_record_pipeline_event(context: dict, status: str) -> None:
    """Record pipeline events without interrupting business execution."""
    try:
        from datalakex.quality.observability import record_pipeline_event
        record_pipeline_event(context, status)
    except Exception:
        logger.exception("Pipeline observability failed: status=%s", status)


def _task_started(context: dict) -> None:
    _safe_record_task_event(context, "RUNNING")


def _task_succeeded(context: dict) -> None:
    _safe_record_task_event(context, "SUCCESS")


def _task_failed(context: dict) -> None:
    _safe_record_task_event(context, "FAILED")


def _task_retrying(context: dict) -> None:
    _safe_record_task_event(context, "UP_FOR_RETRY")


def _task_skipped(context: dict) -> None:
    _safe_record_task_event(context, "SKIPPED")


def _pipeline_succeeded(context: dict) -> None:
    _safe_record_pipeline_event(context, "SUCCESS")


def _pipeline_failed(context: dict) -> None:
    _safe_record_pipeline_event(context, "FAILED")


@dag(
    dag_id="datalakex_financial_pipeline",
    description="Reliability-aware financial data ingestion and reconciliation",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "datalakex",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_execute_callback": _task_started,
        "on_success_callback": _task_succeeded,
        "on_failure_callback": _task_failed,
        "on_retry_callback": _task_retrying,
        "on_skipped_callback": _task_skipped,
    },
    on_success_callback=_pipeline_succeeded,
    on_failure_callback=_pipeline_failed,
    tags=["datalakex", "finance", "data-engineering"],
)
def datalakex_financial_pipeline():

    @task
    def bronze_ingestion() -> str:
        from datalakex.ingestion.csv_ingestion import ingest_csv_to_bronze

        if not SOURCE_CSV.is_file():
            raise FileNotFoundError(
                f"PaySim source dataset not found: {SOURCE_CSV}"
            )

        result = ingest_csv_to_bronze(
            source_path=str(SOURCE_CSV),
            output_root=str(BRONZE_ROOT),
            source_system="paysim",
            chunksize=200_000,
            force=False,
        )

        output_directory = result["output_directory"]

        logger.info(
            "Bronze ingestion status=%s batch_id=%s",
            result["status"],
            result.get("batch_id"),
        )

        return output_directory

    @task
    def silver_transformation(bronze_batch_path: str) -> str:
        from datalakex.processing.silver_transformation import (
            transform_bronze_to_silver,
        )

        result = transform_bronze_to_silver(
            bronze_batch_path=bronze_batch_path,
            output_root=str(SILVER_ROOT),
            batch_size=200_000,
        )

        silver_directory = Path(result["output_directory"]) / "silver"

        if not silver_directory.is_dir():
            raise FileNotFoundError(
                f"Silver transaction directory not found: {silver_directory}"
            )

        logger.info(
            "Silver transformation status=%s valid_records=%s quarantined=%s",
            result["status"],
            result.get("valid_records"),
            result.get("quarantined_records"),
        )

        return str(silver_directory)

    @task
    def generate_feeds(silver_directory: str) -> str:
        from datalakex.ingestion.synthetic_feed_generator import (
            generate_synthetic_feeds,
        )

        result = generate_synthetic_feeds(
            silver_batch_path=silver_directory,
            output_root=str(FEEDS_ROOT),
            batch_size=200_000,
            random_seed=42,
        )

        logger.info(
            "Synthetic feed generation status=%s source_batch_id=%s",
            result["status"],
            result.get("source_batch_id"),
        )

        return result["output_directory"]

    @task
    def gold_reconciliation(
        silver_directory: str,
        feed_directory: str,
    ) -> str:
        from datalakex.processing.reconciliation_engine import (
            reconcile_financial_transactions,
        )

        result = reconcile_financial_transactions(
            silver_batch_path=silver_directory,
            synthetic_feed_batch_path=feed_directory,
            output_root=str(GOLD_ROOT),
            max_settlement_delay=2,
        )

        logger.info(
            "Gold reconciliation status=%s run_id=%s",
            result["status"],
            result.get("run_id"),
        )

        return result["output_directory"]

    @task
    def reconciliation_analytics(gold_directory: str) -> str:
        from datalakex.analytics.reconciliation_analytics import (
            build_reconciliation_analytics,
        )

        result = build_reconciliation_analytics(
            gold_batch_path=gold_directory,
            output_root=str(ANALYTICS_ROOT),
        )

        logger.info(
            "Analytics generation status=%s source_batch_id=%s",
            result["status"],
            result.get("source_batch_id"),
        )

        return result["output_directory"]

    @task
    def warehouse_loading(gold_directory: str) -> dict:
        from datalakex.storage.warehouse_loader import (
            load_gold_reconciliation,
        )

        result = load_gold_reconciliation(
            gold_batch_path=gold_directory,
            chunk_size=50_000,
        )

        logger.info(
            "Warehouse load status=%s batch_key=%s records=%s",
            result["status"],
            result.get("batch_key"),
            result.get("records_loaded"),
        )

        return result

    # Define task dependencies.
    bronze_path = bronze_ingestion()

    silver_path = silver_transformation(bronze_path)

    feeds_path = generate_feeds(silver_path)

    gold_path = gold_reconciliation(
        silver_path,
        feeds_path,
    )

    analytics_path = reconciliation_analytics(gold_path)
    warehouse_result = warehouse_loading(gold_path)

    # Ensure analytics completes before warehouse loading begins.
    analytics_path >> warehouse_result


datalakex_financial_pipeline()
