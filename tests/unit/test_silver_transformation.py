import json

import pandas as pd
import pytest

from datalakex.processing.silver_transformation import (
    transform_bronze_to_silver,
    validate_and_standardize,
)


@pytest.fixture
def sample_records():
    return pd.DataFrame({
        "source_record_id": ["record-001", "record-002", "record-003"],
        "step": [1, 2, 3],
        "type": ["PAYMENT", "TRANSFER", "INVALID"],
        "amount": [100.0, -50.0, 300.0],
        "nameOrig": ["C001", "C002", "C003"],
        "nameDest": ["M001", "C004", "M002"],
        "oldbalanceOrg": [500.0, 400.0, 600.0],
        "newbalanceOrig": [400.0, 450.0, 300.0],
        "oldbalanceDest": [0.0, 100.0, 200.0],
        "newbalanceDest": [100.0, 150.0, 500.0],
        "isFraud": [0, 0, 1],
        "isFlaggedFraud": [0, 0, 0],
        "source_system": ["paysim"] * 3,
        "source_file": ["sample.csv"] * 3,
        "ingestion_batch_id": ["test-batch"] * 3,
        "ingested_at_utc": ["2026-11-30T00:00:00+00:00"] * 3,
    })


def test_valid_and_invalid_records(sample_records):
    valid, quarantine = validate_and_standardize(sample_records)

    assert len(valid) == 1
    assert len(quarantine) == 2
    assert valid.iloc[0]["source_record_id"] == "record-001"
    assert valid.iloc[0]["quality_status"] == "VALID"
    assert "invalid_amount" in quarantine.iloc[0]["quality_errors"]
    assert "invalid_transaction_type" in quarantine.iloc[1]["quality_errors"]


def test_standardized_transaction_types(sample_records):
    sample_records.loc[0, "type"] = " payment "

    valid, _ = validate_and_standardize(sample_records)

    assert valid.iloc[0]["type"] == "PAYMENT"


def test_transformation_and_quarantine(sample_records, tmp_path):
    bronze_dir = tmp_path / "bronze" / "batch_id=test-batch"
    bronze_dir.mkdir(parents=True)

    sample_records.to_parquet(
        bronze_dir / "part-00001.parquet",
        index=False,
    )

    manifest = {
        "batch_id": "test-batch",
        "source_sha256": "test-checksum",
        "total_records": len(sample_records),
        "status": "SUCCESS",
    }

    (bronze_dir / "manifest.json").write_text(json.dumps(manifest))

    result = transform_bronze_to_silver(
        bronze_batch_path=str(bronze_dir),
        output_root=str(tmp_path / "silver"),
        batch_size=2,
    )

    target = tmp_path / "silver" / "batch_id=test-batch"

    silver_files = list((target / "silver").glob("*.parquet"))
    quarantine_files = list((target / "quarantine").glob("*.parquet"))

    assert result["status"] == "SUCCESS"
    assert result["total_records"] == 3
    assert result["valid_records"] == 1
    assert result["quarantined_records"] == 2
    assert len(silver_files) == 1
    assert len(quarantine_files) == 2

    silver_data = pd.read_parquet(silver_files[0])
    quarantine_data = pd.concat(
        [pd.read_parquet(file) for file in quarantine_files],
        ignore_index=True,
    )

    assert len(silver_data) == 1
    assert len(quarantine_data) == 2
    assert "quality_errors" in quarantine_data.columns


def test_transformation_idempotency(sample_records, tmp_path):
    bronze_dir = tmp_path / "bronze" / "batch_id=test-batch"
    bronze_dir.mkdir(parents=True)

    sample_records.to_parquet(
        bronze_dir / "part-00001.parquet",
        index=False,
    )

    manifest = {
        "batch_id": "test-batch",
        "source_sha256": "test-checksum",
        "total_records": len(sample_records),
        "status": "SUCCESS",
    }

    (bronze_dir / "manifest.json").write_text(json.dumps(manifest))

    output_root = tmp_path / "silver"

    transform_bronze_to_silver(
        str(bronze_dir), output_root=str(output_root), batch_size=2
    )

    second = transform_bronze_to_silver(
        str(bronze_dir), output_root=str(output_root), batch_size=2
    )

    assert second["status"] == "SKIPPED_ALREADY_TRANSFORMED"


def test_invalid_batch_size(sample_records, tmp_path):
    bronze_dir = tmp_path / "bronze" / "batch_id=test-batch"
    bronze_dir.mkdir(parents=True)

    sample_records.to_parquet(
        bronze_dir / "part-00001.parquet",
        index=False,
    )

    manifest = {
        "batch_id": "test-batch",
        "source_sha256": "test-checksum",
        "total_records": len(sample_records),
        "status": "SUCCESS",
    }

    (bronze_dir / "manifest.json").write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="batch_size"):
        transform_bronze_to_silver(
            str(bronze_dir),
            output_root=str(tmp_path / "silver"),
            batch_size=0,
        )


def test_missing_required_column_is_rejected(sample_records):
    incomplete = sample_records.drop(columns=["source_system"])

    with pytest.raises(ValueError, match="Missing required columns"):
        validate_and_standardize(incomplete)
