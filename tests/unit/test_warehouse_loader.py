"""Unit tests for the PostgreSQL warehouse loader."""

import json
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from datalakex.storage.warehouse_loader import (
    FACT_COLUMNS,
    _build_fact_row,
    _load_dimension_keys,
    _optional_text,
    _read_manifest,
    _register_batch,
    _required_integer,
    _required_text,
    _to_decimal,
    _validate_batch_registration,
)


SOURCE_BATCH_ID = "16910f90577b0d981bf8ff289714510b"
RUN_ID = "38b0403b-6e12-4826-8109-53704ed55825"
SOURCE_SHA256 = (
    "16910f90577b0d981bf8ff289714510b"
    "b89bc71bff7d3f220f024e287e4eea6b"
)
RECONCILED_AT = datetime(2026, 11, 30, 6, 57, 25, 372261, tzinfo=timezone.utc)


@pytest.fixture
def manifest():
    return {
        "status": "SUCCESS",
        "source_batch_id": SOURCE_BATCH_ID,
        "source_sha256": SOURCE_SHA256,
        "run_id": RUN_ID,
        "rule_version": "1.0.0",
        "reconciled_at_utc": RECONCILED_AT.isoformat(),
        "total_source_records": 2_684_404,
        "total_reconciled_records": 2_684_404,
    }


@pytest.fixture
def dimensions():
    return {
        "statuses": {
            "MATCHED": 1,
            "MISSING_BANK": 2,
            "MISSING_GATEWAY": 3,
            "AMOUNT_MISMATCH": 4,
            "DELAYED_SETTLEMENT": 5,
        },
        "transaction_types": {"PAYMENT": 1, "TRANSFER": 2},
        "source_systems": {"PAYSIM": 1},
    }


@pytest.fixture
def gold_record():
    return {
        "source_record_id": "record-0001",
        "source_batch_id": SOURCE_BATCH_ID,
        "reconciliation_run_id": RUN_ID,
        "reconciliation_status": "MATCHED",
        "source_type": "PAYMENT",
        "source_system": "PAYSIM",
        "source_amount": 125.50,
        "bank_amount": 125.50,
        "gateway_amount": 125.50,
        "settlement_amount": 125.50,
        "source_step": 10,
        "settlement_step": 11,
        "settlement_delay": 1,
        "bank_transaction_id": "BANK-record-0001",
        "bank_status": "POSTED",
        "gateway_transaction_id": "GATEWAY-record-0001",
        "gateway_status": "SUCCESS",
        "settlement_id": "SETTLEMENT-record-0001",
        "settlement_status": "SETTLED",
        "source_file": "paysim.csv",
        "ingestion_batch_id": SOURCE_BATCH_ID,
        "reconciled_at_utc": RECONCILED_AT,
    }


def test_to_decimal_converts_valid_amount():
    assert _to_decimal(125.50, "amount") == Decimal("125.50")


def test_to_decimal_allows_nullable_none():
    assert _to_decimal(None, "bank_amount", nullable=True) is None


@pytest.mark.parametrize("value", [-1, float("inf"), float("nan"), "invalid"])
def test_to_decimal_rejects_invalid_amounts(value):
    with pytest.raises(ValueError):
        _to_decimal(value, "amount")


def test_to_decimal_rejects_none_when_required():
    with pytest.raises(ValueError, match="cannot be NULL"):
        _to_decimal(None, "amount")


def test_required_text_trims_whitespace():
    assert _required_text({"name": "  PAYMENT  "}, "name") == "PAYMENT"


@pytest.mark.parametrize("value", [None, "", "   "])
def test_required_text_rejects_missing_or_blank(value):
    with pytest.raises(ValueError):
        _required_text({"name": value}, "name")


def test_optional_text_trims_whitespace():
    assert _optional_text({"name": "  BANK-123  "}, "name") == "BANK-123"


def test_optional_text_converts_blank_to_none():
    assert _optional_text({"name": "   "}, "name") is None


def test_required_integer_accepts_integer():
    assert _required_integer({"step": 10}, "step") == 10


@pytest.mark.parametrize("value", [None, True, 1.5, "invalid"])
def test_required_integer_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        _required_integer({"step": value}, "step")


def test_read_manifest_accepts_successful_manifest(tmp_path, manifest):
    (tmp_path / "manifest.json").write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    result = _read_manifest(tmp_path)

    assert result["status"] == "SUCCESS"
    assert result["total_reconciled_records"] == 2_684_404


def test_read_manifest_rejects_non_success_status(tmp_path, manifest):
    manifest["status"] = "FAILED"
    (tmp_path / "manifest.json").write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="not SUCCESS"):
        _read_manifest(tmp_path)


def test_read_manifest_rejects_count_mismatch(tmp_path, manifest):
    manifest["total_reconciled_records"] -= 1
    (tmp_path / "manifest.json").write_text(
        json.dumps(manifest),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="counts do not match"):
        _read_manifest(tmp_path)


def test_load_dimension_keys():
    cursor = MagicMock()
    cursor.fetchall.side_effect = [
        [("MATCHED", 1), ("MISSING_BANK", 2)],
        [("PAYMENT", 1), ("TRANSFER", 2)],
        [("PAYSIM", 1)],
    ]

    result = _load_dimension_keys(cursor)

    assert result["statuses"]["MATCHED"] == 1
    assert result["transaction_types"]["TRANSFER"] == 2
    assert result["source_systems"]["PAYSIM"] == 1
    assert cursor.execute.call_count == 3


def test_validate_batch_registration_returns_batch_key(manifest):
    cursor = MagicMock()
    cursor.fetchone.return_value = (
        1,
        SOURCE_SHA256,
        "1.0.0",
        2_684_404,
        2_684_404,
        RECONCILED_AT,
    )

    assert _validate_batch_registration(cursor, manifest) == 1


def test_validate_batch_registration_rejects_checksum_mismatch(manifest):
    cursor = MagicMock()
    cursor.fetchone.return_value = (
        1,
        "0" * 64,
        "1.0.0",
        2_684_404,
        2_684_404,
        RECONCILED_AT,
    )

    with pytest.raises(ValueError, match="checksum"):
        _validate_batch_registration(cursor, manifest)


def test_validate_batch_registration_rejects_unregistered_batch(manifest):
    cursor = MagicMock()
    cursor.fetchone.return_value = None

    with pytest.raises(ValueError, match="not been registered"):
        _validate_batch_registration(cursor, manifest)


def test_register_batch_inserts_and_returns_batch_key(manifest):
    cursor = MagicMock()
    cursor.fetchone.return_value = (
        1,
        SOURCE_SHA256,
        "1.0.0",
        2_684_404,
        2_684_404,
        RECONCILED_AT,
    )

    assert _register_batch(cursor, manifest) == 1
    assert cursor.execute.call_count == 2

    insert_sql, insert_params = cursor.execute.call_args_list[0].args

    assert "INSERT INTO warehouse.dim_batch" in insert_sql
    assert "DO NOTHING" in insert_sql
    assert "DO UPDATE" not in insert_sql
    assert insert_params == (
        SOURCE_BATCH_ID,
        RUN_ID,
        SOURCE_SHA256,
        "1.0.0",
        2_684_404,
        2_684_404,
        RECONCILED_AT,
    )


def test_register_batch_rejects_conflicting_existing_metadata(manifest):
    cursor = MagicMock()
    cursor.fetchone.return_value = (
        1,
        "0" * 64,
        "1.0.0",
        2_684_404,
        2_684_404,
        RECONCILED_AT,
    )

    with pytest.raises(ValueError, match="checksum"):
        _register_batch(cursor, manifest)

    assert cursor.execute.call_count == 2


def test_register_batch_rejects_timezone_naive_timestamp(manifest):
    cursor = MagicMock()
    manifest["reconciled_at_utc"] = "2026-11-30T06:57:25.372261"

    with pytest.raises(ValueError, match="must include a timezone"):
        _register_batch(cursor, manifest)

    cursor.execute.assert_not_called()


def test_build_fact_row_maps_valid_record(manifest, dimensions, gold_record):
    row = _build_fact_row(gold_record, 1, manifest, dimensions)

    assert len(row) == len(FACT_COLUMNS) == 21
    assert row[0] == "record-0001"
    assert row[1:5] == (1, 1, 1, 1)
    assert row[5] == Decimal("125.50")
    assert row[9:12] == (10, 11, 1)
    assert row[-1] == RECONCILED_AT


def test_build_fact_row_supports_missing_bank(manifest, dimensions, gold_record):
    gold_record["reconciliation_status"] = "MISSING_BANK"
    gold_record["bank_amount"] = None
    gold_record["bank_transaction_id"] = None
    gold_record["bank_status"] = None

    row = _build_fact_row(gold_record, 1, manifest, dimensions)

    assert row[2] == dimensions["statuses"]["MISSING_BANK"]
    assert row[6] is None
    assert row[12] is None
    assert row[13] is None


def test_build_fact_row_rejects_wrong_batch(manifest, dimensions, gold_record):
    gold_record["source_batch_id"] = "wrong-batch"

    with pytest.raises(ValueError, match="source_batch_id"):
        _build_fact_row(gold_record, 1, manifest, dimensions)


def test_build_fact_row_rejects_wrong_run(manifest, dimensions, gold_record):
    gold_record["reconciliation_run_id"] = "wrong-run"

    with pytest.raises(ValueError, match="reconciliation_run_id"):
        _build_fact_row(gold_record, 1, manifest, dimensions)


def test_build_fact_row_rejects_inconsistent_settlement_delay(
    manifest,
    dimensions,
    gold_record,
):
    gold_record["settlement_delay"] = 5

    with pytest.raises(ValueError, match="does not match"):
        _build_fact_row(gold_record, 1, manifest, dimensions)


def test_build_fact_row_rejects_unknown_status(manifest, dimensions, gold_record):
    gold_record["reconciliation_status"] = "UNKNOWN_STATUS"

    with pytest.raises(ValueError, match="Missing warehouse dimension"):
        _build_fact_row(gold_record, 1, manifest, dimensions)


def test_build_fact_row_rejects_naive_timestamp(manifest, dimensions, gold_record):
    gold_record["reconciled_at_utc"] = datetime(2026, 11, 30)

    with pytest.raises(ValueError, match="timezone-aware"):
        _build_fact_row(gold_record, 1, manifest, dimensions)
