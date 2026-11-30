import json

import pandas as pd
import pytest

from datalakex.ingestion.csv_ingestion import ingest_csv_to_bronze


@pytest.fixture
def sample_csv(tmp_path):
    source = tmp_path / "sample_transactions.csv"

    df = pd.DataFrame({
        "step": [1, 2, 3, 4, 5],
        "type": ["PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN"],
        "amount": [100.0, 250.0, 500.0, 50.0, 300.0],
        "nameOrig": ["C001", "C002", "C003", "C004", "C005"],
        "nameDest": ["M001", "C006", "C007", "M002", "C008"],
        "isFraud": [0, 0, 1, 0, 0],
    })

    df.to_csv(source, index=False)
    return source


def test_successful_ingestion(sample_csv, tmp_path):
    output_root = tmp_path / "bronze"

    result = ingest_csv_to_bronze(
        str(sample_csv), output_root=str(output_root), chunksize=2
    )

    batch_dir = output_root / f"batch_id={result['batch_id']}"
    parquet_files = sorted(batch_dir.glob("part-*.parquet"))

    assert result["status"] == "SUCCESS"
    assert result["total_records"] == 5
    assert result["total_parts"] == 3
    assert len(parquet_files) == 3

    actual = pd.concat(
        [pd.read_parquet(file) for file in parquet_files],
        ignore_index=True,
    )

    assert len(actual) == 5
    assert actual["source_system"].eq("paysim").all()
    assert actual["source_file"].eq(sample_csv.name).all()
    assert actual["ingestion_batch_id"].eq(result["batch_id"]).all()
    assert actual["source_record_id"].is_unique
    assert actual["ingested_at_utc"].notna().all()

    manifest = json.loads((batch_dir / "manifest.json").read_text())
    assert manifest["status"] == "SUCCESS"
    assert manifest["total_records"] == 5
    assert manifest["source_sha256"] == result["source_sha256"]


def test_rerun_skips_already_ingested_file(sample_csv, tmp_path):
    output_root = tmp_path / "bronze"

    first = ingest_csv_to_bronze(
        str(sample_csv), output_root=str(output_root), chunksize=2
    )
    second = ingest_csv_to_bronze(
        str(sample_csv), output_root=str(output_root), chunksize=2
    )

    assert first["batch_id"] == second["batch_id"]
    assert second["status"] == "SKIPPED_ALREADY_INGESTED"


def test_missing_source_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest_csv_to_bronze(
            str(tmp_path / "missing.csv"),
            output_root=str(tmp_path / "bronze"),
        )


def test_invalid_chunk_size(sample_csv, tmp_path):
    with pytest.raises(ValueError, match="chunksize"):
        ingest_csv_to_bronze(
            str(sample_csv),
            output_root=str(tmp_path / "bronze"),
            chunksize=0,
        )


def test_empty_csv(tmp_path):
    empty_source = tmp_path / "empty.csv"
    empty_source.write_text("step,type,amount\n")

    with pytest.raises(ValueError, match="no records"):
        ingest_csv_to_bronze(
            str(empty_source),
            output_root=str(tmp_path / "bronze"),
            chunksize=2,
        )
