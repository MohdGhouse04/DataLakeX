"""Unit tests for reconciliation analytics transformations."""

import json

import duckdb
import pytest

from datalakex.analytics.reconciliation_analytics import (
    build_reconciliation_analytics,
)


BATCH_ID = "test-batch-001"
RUN_ID = "test-run-001"


@pytest.fixture
def gold_batch(tmp_path):
    """Create a small Gold dataset and its manifest."""

    gold_dir = tmp_path / "gold" / f"batch_id={BATCH_ID}"
    gold_dir.mkdir(parents=True)

    parquet_path = gold_dir / "reconciliation.parquet"

    con = duckdb.connect()
    con.execute("""
        CREATE TABLE transactions (
            source_record_id VARCHAR,
            source_amount DOUBLE,
            reconciliation_status VARCHAR,
            source_batch_id VARCHAR,
            reconciliation_run_id VARCHAR
        )
    """)

    con.execute("""
        INSERT INTO transactions VALUES
        ('txn-001', 100.00, 'MATCHED', ?, ?),
        ('txn-002', 200.00, 'MATCHED', ?, ?),
        ('txn-003', 300.00, 'MISSING_BANK', ?, ?),
        ('txn-004', 400.00, 'AMOUNT_MISMATCH', ?, ?),
        ('txn-005', 500.00, 'DELAYED_SETTLEMENT', ?, ?),
        ('txn-006', 600.00, 'MISSING_GATEWAY', ?, ?)
    """, [BATCH_ID, RUN_ID] * 6)

    con.execute(
        f"COPY transactions TO '{parquet_path}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    con.close()

    manifest = {
        "status": "SUCCESS",
        "source_batch_id": BATCH_ID,
        "run_id": RUN_ID,
    }

    with (gold_dir / "manifest.json").open("w", encoding="utf-8") as file:
        json.dump(manifest, file)

    return gold_dir


def test_build_reconciliation_analytics(gold_batch, tmp_path):
    """Verify summary aggregation and exception amount."""

    output_root = tmp_path / "analytics"

    result = build_reconciliation_analytics(gold_batch, output_root)

    assert result["status"] == "SUCCESS"
    assert result["total_source_records"] == 6
    assert result["summary_rows"] == 5

    summary_path = (
        output_root
        / f"batch_id={BATCH_ID}"
        / "reconciliation_summary.parquet"
    )

    con = duckdb.connect()
    totals = con.execute(
        f"""
        SELECT
            SUM(transaction_count),
            SUM(exception_amount),
            SUM(transaction_percentage)
        FROM read_parquet('{summary_path}')
        """
    ).fetchone()
    con.close()

    assert totals[0] == 6
    assert totals[1] == 1800.00
    assert totals[2] == pytest.approx(100.0, abs=0.02)


def test_analytics_idempotency(gold_batch, tmp_path):
    """Verify repeated execution does not overwrite successful output."""

    output_root = tmp_path / "analytics"

    first = build_reconciliation_analytics(gold_batch, output_root)
    second = build_reconciliation_analytics(gold_batch, output_root)

    assert first["status"] == "SUCCESS"
    assert second["status"] == "SKIPPED_ALREADY_ANALYZED"


def test_reject_missing_gold_batch(tmp_path):
    """Reject a nonexistent Gold batch."""

    with pytest.raises(FileNotFoundError):
        build_reconciliation_analytics(tmp_path / "missing")


def test_reject_failed_gold_manifest(gold_batch, tmp_path):
    """Reject a Gold batch whose manifest is not successful."""

    manifest_path = gold_batch / "manifest.json"

    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)

    manifest["status"] = "FAILED"

    with manifest_path.open("w", encoding="utf-8") as file:
        json.dump(manifest, file)

    with pytest.raises(ValueError, match="not successful"):
        build_reconciliation_analytics(gold_batch, tmp_path / "analytics")


def test_reject_inconsistent_batch_lineage(gold_batch, tmp_path):
    """Reject Gold records with inconsistent source batch IDs."""

    parquet_path = gold_batch / "reconciliation.parquet"
    modified_dir = tmp_path / "modified_gold"
    modified_dir.mkdir()

    con = duckdb.connect()
    con.execute(
        f"""
        CREATE TABLE modified AS
        SELECT * REPLACE (
            CASE
                WHEN source_record_id = 'txn-001'
                THEN 'incorrect-batch'
                ELSE source_batch_id
            END AS source_batch_id
        )
        FROM read_parquet('{parquet_path}')
        """
    )
    con.execute(
        f"COPY modified TO '{modified_dir / 'reconciliation.parquet'}' "
        "(FORMAT PARQUET)"
    )
    con.close()

    manifest = {
        "status": "SUCCESS",
        "source_batch_id": BATCH_ID,
        "run_id": RUN_ID,
    }

    with (modified_dir / "manifest.json").open("w", encoding="utf-8") as file:
        json.dump(manifest, file)

    with pytest.raises(ValueError, match="inconsistent source batch IDs"):
        build_reconciliation_analytics(
            modified_dir,
            tmp_path / "analytics",
        )


def create_modified_gold(gold_batch, destination, query):
    """Create a modified Gold dataset for integrity testing."""

    destination.mkdir(parents=True)

    output_path = destination / "reconciliation.parquet"

    con = duckdb.connect()
    con.execute(
        f"""
        CREATE TABLE modified AS
        {query}
        """
    )
    con.execute(
        f"COPY modified TO '{output_path}' (FORMAT PARQUET)"
    )
    con.close()

    manifest = {
        "status": "SUCCESS",
        "source_batch_id": BATCH_ID,
        "run_id": RUN_ID,
    }

    with (destination / "manifest.json").open("w", encoding="utf-8") as file:
        json.dump(manifest, file)

    return destination


def test_reject_duplicate_source_record_ids(gold_batch, tmp_path):
    """Reject duplicate source transaction identifiers."""

    source_path = gold_batch / "reconciliation.parquet"


    modified = create_modified_gold(
        gold_batch,
        tmp_path / "duplicate_gold",
        f"""
        SELECT * FROM read_parquet('{source_path}')
        UNION ALL
        SELECT * FROM read_parquet('{source_path}')
        WHERE source_record_id = 'txn-001'
        """,
    )

    with pytest.raises(ValueError, match="duplicate source record IDs"):
        build_reconciliation_analytics(modified, tmp_path / "analytics")


def test_reject_invalid_source_amount(gold_batch, tmp_path):
    """Reject negative transaction amounts."""

    source_path = gold_batch / "reconciliation.parquet"


    modified = create_modified_gold(
        gold_batch,
        tmp_path / "invalid_amount_gold",
        f"""
        SELECT * REPLACE (
            CASE
                WHEN source_record_id = 'txn-001' THEN -100.00
                ELSE source_amount
            END AS source_amount
        )
        FROM read_parquet('{source_path}')
        """,
    )

    with pytest.raises(ValueError, match="invalid source amounts"):
        build_reconciliation_analytics(modified, tmp_path / "analytics")


def test_reject_null_source_batch_lineage(gold_batch, tmp_path):
    """Reject missing source batch lineage."""

    source_path = gold_batch / "reconciliation.parquet"


    modified = create_modified_gold(
        gold_batch,
        tmp_path / "null_lineage_gold",
        f"""
        SELECT * REPLACE (
            CASE
                WHEN source_record_id = 'txn-001' THEN NULL
                ELSE source_batch_id
            END AS source_batch_id
        )
        FROM read_parquet('{source_path}')
        """,
    )

    with pytest.raises(ValueError, match="inconsistent source batch IDs"):
        build_reconciliation_analytics(modified, tmp_path / "analytics")


def test_reject_corrupted_existing_analytics_output(gold_batch, tmp_path):
    """Do not skip an existing analytics output with a changed checksum."""

    output_root = tmp_path / "analytics"

    result = build_reconciliation_analytics(gold_batch, output_root)
    assert result["status"] == "SUCCESS"

    output_dir = output_root / f"batch_id={BATCH_ID}"
    summary_path = output_dir / "reconciliation_summary.parquet"

    summary_path.write_bytes(b"corrupted parquet data")

    with pytest.raises(FileExistsError, match="failed integrity"):
        build_reconciliation_analytics(gold_batch, output_root)
