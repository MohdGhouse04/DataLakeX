"""Batch-based Bronze-to-Silver transformation and data quality validation."""

import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq


RULE_VERSION = "1.0.0"

VALID_TRANSACTION_TYPES = {
    "CASH_IN",
    "CASH_OUT",
    "DEBIT",
    "PAYMENT",
    "TRANSFER",
}

NUMERIC_COLUMNS = [
    "step",
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
]

REQUIRED_COLUMNS = [
    "source_record_id",
    "step",
    "type",
    "amount",
    "nameOrig",
    "nameDest",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
    "source_system",
    "source_file",
    "ingestion_batch_id",
    "ingested_at_utc",
]


def validate_and_standardize(chunk: pd.DataFrame):
    """Return valid standardized records and quarantined records."""

    df = chunk.copy()
    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(df.columns))

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {', '.join(missing_columns)}"
        )

    for column in NUMERIC_COLUMNS:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    for column in ["type", "nameOrig", "nameDest", "source_record_id"]:
        df[column] = df[column].astype("string").str.strip()

    df["type"] = df["type"].str.upper()

    errors = pd.DataFrame(index=df.index)

    for column in REQUIRED_COLUMNS:
        errors[column] = df[column].isna() | (
            df[column].astype("string").str.strip().eq("")
            if df[column].dtype.name in ("string", "object")
            else False
        )

    errors["invalid_step"] = (
        ~df["step"].map(lambda value: pd.notna(value))
        | (df["step"] <= 0)
        | (df["step"] % 1 != 0)
    )

    errors["invalid_transaction_type"] = ~df["type"].isin(
        VALID_TRANSACTION_TYPES
    )

    errors["invalid_amount"] = (
        ~df["amount"].map(lambda value: pd.notna(value))
        | ~df["amount"].map(lambda value: pd.notna(value) and abs(value) != float("inf"))
        | (df["amount"] < 0)
    )

    balance_columns = [
        "oldbalanceOrg",
        "newbalanceOrig",
        "oldbalanceDest",
        "newbalanceDest",
    ]

    for column in balance_columns:
        errors[f"invalid_{column}"] = (
            ~df[column].map(lambda value: pd.notna(value))
            | ~df[column].map(
                lambda value: pd.notna(value) and abs(value) != float("inf")
            )
            | (df[column] < 0)
        )

    for column in ["isFraud", "isFlaggedFraud"]:
        errors[f"invalid_{column}"] = ~df[column].isin([0, 1])

    invalid_mask = errors.any(axis=1)

    quarantine = df.loc[invalid_mask].copy()

    if not quarantine.empty:
        quarantine["quality_errors"] = errors.loc[invalid_mask].apply(
            lambda row: ";".join(row.index[row].tolist()),
            axis=1,
        )

    valid = df.loc[~invalid_mask].copy()
    valid["step"] = valid["step"].astype("int64")
    valid["isFraud"] = valid["isFraud"].astype("int8")
    valid["isFlaggedFraud"] = valid["isFlaggedFraud"].astype("int8")
    valid["quality_status"] = "VALID"

    return valid, quarantine


def transform_bronze_to_silver(
    bronze_batch_path: str,
    output_root: str = "data/processed/silver/paysim",
    batch_size: int = 200_000,
) -> dict:
    """Validate Bronze records and publish Silver and quarantine Parquet data."""

    source = Path(bronze_batch_path)

    if not source.is_dir():
        raise FileNotFoundError(f"Bronze batch not found: {source}")

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    source_manifest_path = source / "manifest.json"

    if not source_manifest_path.is_file():
        raise FileNotFoundError("Bronze manifest not found")

    source_manifest = json.loads(source_manifest_path.read_text())

    if source_manifest.get("status") != "SUCCESS":
        raise ValueError("Bronze source batch is not marked SUCCESS")

    parquet_files = sorted(source.glob("part-*.parquet"))

    if not parquet_files:
        raise ValueError("No Bronze Parquet files found")

    batch_id = source_manifest["batch_id"]
    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)

    target = root / f"batch_id={batch_id}"

    if target.exists():
        manifest_path = target / "manifest.json"

        if manifest_path.is_file():
            existing = json.loads(manifest_path.read_text())

            if (
                existing.get("status") == "SUCCESS"
                and existing.get("source_sha256")
                == source_manifest.get("source_sha256")
                and existing.get("rule_version") == RULE_VERSION
            ):
                return {
                    **existing,
                    "output_directory": str(target),
                    "status": "SKIPPED_ALREADY_TRANSFORMED",
                }

        raise FileExistsError(f"Existing incomplete Silver batch: {target}")

    temp = root / f".tmp-{uuid.uuid4().hex}"
    silver_dir = temp / "silver"
    quarantine_dir = temp / "quarantine"
    silver_dir.mkdir(parents=True)
    quarantine_dir.mkdir(parents=True)

    total_records = 0
    valid_records = 0
    quarantined_records = 0
    silver_parts = 0
    quarantine_parts = 0

    try:
        for parquet_file in parquet_files:
            parquet = pq.ParquetFile(parquet_file)

            for batch in parquet.iter_batches(batch_size=batch_size):
                chunk = batch.to_pandas()
                total_records += len(chunk)

                valid, quarantine = validate_and_standardize(chunk)

                if not valid.empty:
                    silver_parts += 1
                    valid.to_parquet(
                        silver_dir / f"part-{silver_parts:05d}.parquet",
                        engine="pyarrow",
                        compression="snappy",
                        index=False,
                    )
                    valid_records += len(valid)

                if not quarantine.empty:
                    quarantine_parts += 1
                    quarantine.to_parquet(
                        quarantine_dir
                        / f"part-{quarantine_parts:05d}.parquet",
                        engine="pyarrow",
                        compression="snappy",
                        index=False,
                    )
                    quarantined_records += len(quarantine)

        if total_records != source_manifest["total_records"]:
            raise ValueError("Bronze record count does not match its manifest")

        manifest = {
            "batch_id": batch_id,
            "source_sha256": source_manifest["source_sha256"],
            "source_layer": "BRONZE",
            "target_layer": "SILVER",
            "rule_version": RULE_VERSION,
            "processed_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_records": total_records,
            "valid_records": valid_records,
            "quarantined_records": quarantined_records,
            "silver_parts": silver_parts,
            "quarantine_parts": quarantine_parts,
            "output_format": "parquet",
            "compression": "snappy",
            "status": "SUCCESS",
        }

        (temp / "manifest.json").write_text(
            json.dumps(manifest, indent=4)
        )

        temp.rename(target)

        return {
            **manifest,
            "output_directory": str(target),
            "status": "SUCCESS",
        }

    except Exception:
        shutil.rmtree(temp, ignore_errors=True)
        raise
