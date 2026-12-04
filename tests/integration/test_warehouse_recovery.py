"""Integration tests for warehouse idempotency and transaction recovery."""

import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dotenv import dotenv_values

from datalakex.storage.postgres import create_connection
from datalakex.storage.warehouse_loader import load_gold_reconciliation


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


def _make_record(
    source_batch_id: str,
    run_id: str,
    record_number: int,
    reconciliation_status: str = "MATCHED",
) -> dict:
    """Build a Gold record using the real reconciliation output schema."""

    source_record_id = f"{source_batch_id[:16]}:{record_number:012d}"
    amount = 125.50 + record_number

    return {
        "source_record_id": source_record_id,
        "source_type": "PAYMENT",
        "source_amount": amount,
        "source_step": 100,
        "bank_transaction_id": f"BANK-{source_record_id}",
        "bank_amount": amount,
        "bank_status": "POSTED",
        "gateway_transaction_id": f"GATEWAY-{source_record_id}",
        "gateway_amount": amount,
        "gateway_status": "SUCCESS",
        "settlement_id": f"SETTLEMENT-{source_record_id}",
        "settlement_amount": amount,
        "settlement_status": "SETTLED",
        "settlement_step": 101,
        "settlement_delay": 1,
        "reconciliation_status": reconciliation_status,
        "source_system": "paysim",
        "source_file": "integration_test.csv",
        "ingestion_batch_id": source_batch_id,
        "source_batch_id": source_batch_id,
        "reconciliation_run_id": run_id,
        "reconciled_at_utc": datetime.now(timezone.utc),
    }


def _write_artifacts(
    tmp_path: Path,
    records: list[dict],
    source_batch_id: str,
    run_id: str,
) -> Path:
    """Write a minimal Gold artifact and its matching analytics manifest."""

    batch_dir_name = f"batch_id={source_batch_id}"

    gold_dir = (
        tmp_path
        / "data"
        / "processed"
        / "gold"
        / "reconciliation"
        / batch_dir_name
    )
    analytics_dir = (
        tmp_path
        / "data"
        / "processed"
        / "analytics"
        / "reconciliation"
        / batch_dir_name
    )

    gold_dir.mkdir(parents=True, exist_ok=True)
    analytics_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = gold_dir / "reconciliation.parquet"
    table = pa.Table.from_pylist(records)
    pq.write_table(table, parquet_path, compression="zstd")

    parquet_sha256 = hashlib.sha256(parquet_path.read_bytes()).hexdigest()
    reconciled_at = records[0]["reconciled_at_utc"].isoformat()

    gold_manifest = {
        "source_batch_id": source_batch_id,
        "source_sha256": hashlib.sha256(
            source_batch_id.encode("utf-8")
        ).hexdigest(),
        "source_layer": "SILVER",
        "target_layer": "GOLD_RECONCILIATION",
        "run_id": run_id,
        "rule_version": "1.0.0",
        "reconciled_at_utc": reconciled_at,
        "total_source_records": len(records),
        "total_reconciled_records": len(records),
        "status": "SUCCESS",
    }

    analytics_manifest = {
        "source_layer": "GOLD_RECONCILIATION",
        "target_layer": "ANALYTICS",
        "source_batch_id": source_batch_id,
        "reconciliation_run_id": run_id,
        "rule_version": "1.0.0",
        "source_parquet_sha256": parquet_sha256,
        "total_source_records": len(records),
        "status": "SUCCESS",
    }

    (gold_dir / "manifest.json").write_text(
        json.dumps(gold_manifest, indent=2)
    )
    (analytics_dir / "manifest.json").write_text(
        json.dumps(analytics_manifest, indent=2)
    )

    return gold_dir


def _database_counts(source_batch_id: str, run_id: str) -> tuple[int, int]:
    """Return the batch registration count and its associated fact count."""

    with create_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT batch_key
                FROM warehouse.dim_batch
                WHERE source_batch_id = %s
                  AND reconciliation_run_id = %s
                """,
                (source_batch_id, run_id),
            )
            batch_rows = cursor.fetchall()

            if not batch_rows:
                return 0, 0

            batch_keys = [row[0] for row in batch_rows]

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM warehouse.fact_reconciliation
                WHERE batch_key = ANY(%s)
                """,
                (batch_keys,),
            )
            fact_count = cursor.fetchone()[0]

            return len(batch_rows), fact_count


def _new_test_identity() -> tuple[str, str]:
    return uuid.uuid4().hex, str(uuid.uuid4())


def test_repeated_warehouse_load_is_idempotent(
    tmp_path,
    test_database,
):
    """Loading the same complete batch twice must not duplicate facts."""

    source_batch_id, run_id = _new_test_identity()

    records = [
        _make_record(source_batch_id, run_id, 1),
        _make_record(source_batch_id, run_id, 2),
    ]

    gold_dir = _write_artifacts(
        tmp_path,
        records,
        source_batch_id,
        run_id,
    )

    first_result = load_gold_reconciliation(gold_dir, chunk_size=1)
    second_result = load_gold_reconciliation(gold_dir, chunk_size=1)

    assert first_result["status"] == "SUCCESS"
    assert first_result["records_loaded"] == 2

    assert second_result["status"] == "SKIPPED_ALREADY_LOADED"
    assert second_result["records_loaded"] == 2

    assert _database_counts(source_batch_id, run_id) == (1, 2)


def test_failed_load_rolls_back_and_successful_retry_is_idempotent(
    tmp_path,
    test_database,
):
    """A failed load must roll back registration and facts before retry."""

    source_batch_id, run_id = _new_test_identity()

    records = [
        _make_record(source_batch_id, run_id, 1),
        _make_record(
            source_batch_id,
            run_id,
            2,
            reconciliation_status="INVALID_STATUS",
        ),
    ]

    gold_dir = _write_artifacts(
        tmp_path,
        records,
        source_batch_id,
        run_id,
    )

    # The invalid dimension value should fail after batch registration.
    with pytest.raises((ValueError, KeyError)):
        load_gold_reconciliation(gold_dir, chunk_size=1)

    # Both the batch registration and any facts must have rolled back.
    assert _database_counts(source_batch_id, run_id) == (0, 0)

    # Repair the invalid record and regenerate both manifests/checksum.
    records[1]["reconciliation_status"] = "MATCHED"

    gold_dir = _write_artifacts(
        tmp_path,
        records,
        source_batch_id,
        run_id,
    )

    retry_result = load_gold_reconciliation(gold_dir, chunk_size=1)

    assert retry_result["status"] == "SUCCESS"
    assert retry_result["records_loaded"] == 2
    assert _database_counts(source_batch_id, run_id) == (1, 2)

    # A further retry must skip rather than insert duplicates.
    repeated_result = load_gold_reconciliation(gold_dir, chunk_size=1)

    assert repeated_result["status"] == "SKIPPED_ALREADY_LOADED"
    assert _database_counts(source_batch_id, run_id) == (1, 2)
