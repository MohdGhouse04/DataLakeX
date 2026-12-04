"""Bulk loader for Gold reconciliation Parquet data into PostgreSQL."""

import hashlib
import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from datalakex.storage.postgres import create_connection


DEFAULT_CHUNK_SIZE = 50_000

FACT_COLUMNS = (
    "source_record_id",
    "batch_key",
    "status_key",
    "transaction_type_key",
    "source_system_key",
    "source_amount",
    "bank_amount",
    "gateway_amount",
    "settlement_amount",
    "source_step",
    "settlement_step",
    "settlement_delay",
    "bank_transaction_id",
    "bank_status",
    "gateway_transaction_id",
    "gateway_status",
    "settlement_id",
    "settlement_status",
    "source_file",
    "ingestion_batch_id",
    "reconciled_at_utc",
)


def _read_manifest(batch_path: Path) -> dict[str, Any]:
    """Read and validate the Gold reconciliation manifest."""

    manifest_path = batch_path / "manifest.json"

    if not manifest_path.is_file():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")

    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)

    required = {
        "status",
        "source_batch_id",
        "source_sha256",
        "run_id",
        "rule_version",
        "reconciled_at_utc",
        "total_source_records",
        "total_reconciled_records",
    }

    missing = required.difference(manifest)

    if missing:
        raise ValueError(
            f"Gold manifest is missing required fields: {sorted(missing)}"
        )

    if manifest["status"] != "SUCCESS":
        raise ValueError("Gold reconciliation manifest is not SUCCESS.")

    if manifest["total_source_records"] != manifest["total_reconciled_records"]:
        raise ValueError("Gold source and reconciled record counts do not match.")

    return manifest


def _to_decimal(value: Any, field_name: str, nullable: bool = False):
    """Convert a numeric value into a validated two-decimal Decimal."""

    if value is None:
        if nullable:
            return None
        raise ValueError(f"{field_name} cannot be NULL.")

    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Invalid monetary value in {field_name}: {value}") from exc

    if not amount.is_finite() or amount < 0:
        raise ValueError(f"{field_name} must be finite and nonnegative.")

    amount = amount.quantize(Decimal("0.01"))

    if amount > Decimal("999999999999999999.99"):
        raise ValueError(f"{field_name} exceeds NUMERIC(20,2) capacity.")

    return amount


def _required_text(record: dict, field_name: str) -> str:
    """Return a nonempty string field."""

    value = record.get(field_name)

    if value is None or not str(value).strip():
        raise ValueError(f"Required field {field_name} is missing or blank.")

    return str(value).strip()


def _optional_text(record: dict, field_name: str):
    """Return an optional trimmed string."""

    value = record.get(field_name)

    if value is None:
        return None

    value = str(value).strip()
    return value or None


def _required_integer(record: dict, field_name: str) -> int:
    """Validate an integer-valued field."""

    value = record.get(field_name)

    if value is None or isinstance(value, bool):
        raise ValueError(f"Required integer field {field_name} is invalid.")

    try:
        converted = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid integer in {field_name}: {value}") from exc

    if converted != value:
        raise ValueError(f"{field_name} must be an integer.")

    return converted


def _load_dimension_keys(cursor) -> dict[str, dict]:
    """Load dimension lookup values into memory."""

    cursor.execute(
        """
        SELECT status_code, status_key
        FROM warehouse.dim_reconciliation_status
        """
    )
    statuses = dict(cursor.fetchall())

    cursor.execute(
        """
        SELECT transaction_type_code, transaction_type_key
        FROM warehouse.dim_transaction_type
        """
    )
    transaction_types = dict(cursor.fetchall())

    cursor.execute(
        """
        SELECT source_system_code, source_system_key
        FROM warehouse.dim_source_system
        """
    )
    source_systems = dict(cursor.fetchall())

    return {
        "statuses": statuses,
        "transaction_types": transaction_types,
        "source_systems": source_systems,
    }


def _validate_batch_registration(cursor, manifest: dict) -> int:
    """Verify that the manifest matches the registered warehouse batch."""

    cursor.execute(
        """
        SELECT
            batch_key,
            source_sha256,
            reconciliation_rule_version,
            source_record_count,
            reconciled_record_count,
            reconciled_at_utc
        FROM warehouse.dim_batch
        WHERE source_batch_id = %s
          AND reconciliation_run_id = %s
        """,
        (
            manifest["source_batch_id"],
            manifest["run_id"],
        ),
    )

    batch = cursor.fetchone()

    if batch is None:
        raise ValueError("Gold batch has not been registered in dim_batch.")

    batch_key, checksum, rule_version, source_count, reconciled_count, timestamp = batch

    expected_timestamp = datetime.fromisoformat(
        manifest["reconciled_at_utc"]
    )

    if checksum.strip() != manifest["source_sha256"]:
        raise ValueError("Registered batch checksum does not match Gold manifest.")

    if rule_version != manifest["rule_version"]:
        raise ValueError("Registered reconciliation rule version does not match.")

    if source_count != manifest["total_source_records"]:
        raise ValueError("Registered source count does not match Gold manifest.")

    if reconciled_count != manifest["total_reconciled_records"]:
        raise ValueError("Registered reconciled count does not match Gold manifest.")

    if timestamp != expected_timestamp:
        raise ValueError("Registered reconciliation timestamp does not match.")

    return batch_key


def _register_batch(cursor, manifest: dict) -> int:
    """Register a Gold batch once and verify its immutable metadata."""

    try:
        reconciled_at = datetime.fromisoformat(
            manifest["reconciled_at_utc"]
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            "Gold manifest contains an invalid reconciliation timestamp."
        ) from exc

    if reconciled_at.tzinfo is None or reconciled_at.utcoffset() is None:
        raise ValueError(
            "Gold reconciliation timestamp must include a timezone."
        )

    cursor.execute(
        """
        INSERT INTO warehouse.dim_batch (
            source_batch_id,
            reconciliation_run_id,
            source_sha256,
            reconciliation_rule_version,
            source_record_count,
            reconciled_record_count,
            reconciled_at_utc
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_batch_id, reconciliation_run_id)
        DO NOTHING
        """,
        (
            manifest["source_batch_id"],
            manifest["run_id"],
            manifest["source_sha256"],
            manifest["rule_version"],
            manifest["total_source_records"],
            manifest["total_reconciled_records"],
            reconciled_at,
        ),
    )

    return _validate_batch_registration(cursor, manifest)


def _build_fact_row(
    record: dict,
    batch_key: int,
    manifest: dict,
    dimensions: dict,
) -> tuple:
    """Validate a Gold record and map it to the warehouse fact schema."""

    source_record_id = _required_text(record, "source_record_id")
    source_batch_id = _required_text(record, "source_batch_id")
    run_id = _required_text(record, "reconciliation_run_id")

    if source_batch_id != manifest["source_batch_id"]:
        raise ValueError("Record source_batch_id does not match its manifest.")

    if run_id != manifest["run_id"]:
        raise ValueError("Record reconciliation_run_id does not match its manifest.")

    status_code = _required_text(record, "reconciliation_status").upper()
    transaction_type_code = _required_text(record, "source_type").upper()
    source_system_code = _required_text(record, "source_system").upper()

    try:
        status_key = dimensions["statuses"][status_code]
        transaction_type_key = dimensions["transaction_types"][transaction_type_code]
        source_system_key = dimensions["source_systems"][source_system_code]
    except KeyError as exc:
        raise ValueError(f"Missing warehouse dimension value: {exc}") from exc

    source_amount = _to_decimal(record.get("source_amount"), "source_amount")
    bank_amount = _to_decimal(record.get("bank_amount"), "bank_amount", nullable=True)
    gateway_amount = _to_decimal(
        record.get("gateway_amount"), "gateway_amount", nullable=True
    )
    settlement_amount = _to_decimal(
        record.get("settlement_amount"), "settlement_amount"
    )

    source_step = _required_integer(record, "source_step")
    settlement_step = _required_integer(record, "settlement_step")
    settlement_delay = _required_integer(record, "settlement_delay")

    if source_step <= 0:
        raise ValueError("source_step must be positive.")

    if settlement_step < source_step:
        raise ValueError("settlement_step cannot precede source_step.")

    if settlement_delay != settlement_step - source_step:
        raise ValueError("settlement_delay does not match the source and settlement steps.")

    reconciled_at = record.get("reconciled_at_utc")

    if not isinstance(reconciled_at, datetime) or reconciled_at.tzinfo is None:
        raise ValueError("reconciled_at_utc must be a timezone-aware timestamp.")

    source_file = _required_text(record, "source_file")
    ingestion_batch_id = _required_text(record, "ingestion_batch_id")

    return (
        source_record_id,
        batch_key,
        status_key,
        transaction_type_key,
        source_system_key,
        source_amount,
        bank_amount,
        gateway_amount,
        settlement_amount,
        source_step,
        settlement_step,
        settlement_delay,
        _optional_text(record, "bank_transaction_id"),
        _optional_text(record, "bank_status"),
        _optional_text(record, "gateway_transaction_id"),
        _optional_text(record, "gateway_status"),
        _optional_text(record, "settlement_id"),
        _optional_text(record, "settlement_status"),
        source_file,
        ingestion_batch_id,
        reconciled_at,
    )



def _verify_gold_artifact(
    batch_path: Path,
    manifest: dict,
    parquet_path: Path,
) -> str:
    """Verify Gold Parquet against its downstream analytics manifest."""

    analytics_manifest_path = (
        batch_path.parents[2]
        / "analytics"
        / "reconciliation"
        / batch_path.name
        / "manifest.json"
    )

    if not analytics_manifest_path.is_file():
        raise FileNotFoundError(
            f"Analytics manifest not found: {analytics_manifest_path}"
        )

    with analytics_manifest_path.open(encoding="utf-8") as file:
        analytics_manifest = json.load(file)

    if analytics_manifest.get("status") != "SUCCESS":
        raise ValueError("Analytics manifest is not SUCCESS.")

    expected_metadata = {
        "source_batch_id": manifest["source_batch_id"],
        "reconciliation_run_id": manifest["run_id"],
        "rule_version": manifest["rule_version"],
    }

    for key, expected in expected_metadata.items():
        if analytics_manifest.get(key) != expected:
            raise ValueError(
                f"Analytics manifest {key} does not match Gold manifest."
            )

    expected_sha256 = analytics_manifest.get("source_parquet_sha256")

    if not isinstance(expected_sha256, str) or len(expected_sha256) != 64:
        raise ValueError("Analytics manifest has an invalid Gold SHA-256.")

    digest = hashlib.sha256()

    with parquet_path.open("rb") as file:
        for block in iter(lambda: file.read(8 * 1024 * 1024), b""):
            digest.update(block)

    actual_sha256 = digest.hexdigest()

    if actual_sha256 != expected_sha256:
        raise ValueError(
            "Gold Parquet checksum does not match the analytics manifest."
        )

    return actual_sha256


def load_gold_reconciliation(
    gold_batch_path: str | Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> dict:
    """Load Gold reconciliation records into PostgreSQL atomically."""

    batch_path = Path(gold_batch_path)

    if not batch_path.is_dir():
        raise FileNotFoundError(f"Gold batch directory not found: {batch_path}")

    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive.")

    parquet_path = batch_path / "reconciliation.parquet"

    if not parquet_path.is_file():
        raise FileNotFoundError(f"Gold Parquet file not found: {parquet_path}")

    manifest = _read_manifest(batch_path)

    _verify_gold_artifact(
        batch_path,
        manifest,
        parquet_path,
    )

    parquet_file = pq.ParquetFile(parquet_path)

    expected_count = manifest["total_reconciled_records"]

    if parquet_file.metadata.num_rows != expected_count:
        raise ValueError("Gold Parquet row count does not match its manifest.")

    required_columns = set(FACT_COLUMNS).difference(
        {
            "batch_key",
            "status_key",
            "transaction_type_key",
            "source_system_key",
        }
    )
    actual_columns = set(parquet_file.schema_arrow.names)

    if not required_columns.issubset(actual_columns):
        missing = sorted(required_columns.difference(actual_columns))
        raise ValueError(f"Gold Parquet is missing required columns: {missing}")

    copy_columns = ", ".join(FACT_COLUMNS)
    insert_columns = ", ".join(FACT_COLUMNS)

    select_columns = ", ".join(
        f"staging_fact.{column}" for column in FACT_COLUMNS
    )

    loaded_count = 0
    chunks_processed = 0

    with create_connection() as connection:
        with connection.cursor() as cursor:
            batch_key = _register_batch(cursor, manifest)

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM warehouse.fact_reconciliation
                WHERE batch_key = %s
                """,
                (batch_key,),
            )
            existing_count = cursor.fetchone()[0]

            if existing_count == expected_count:
                return {
                    "status": "SKIPPED_ALREADY_LOADED",
                    "batch_key": batch_key,
                    "records_loaded": existing_count,
                    "chunks_processed": 0,
                }

            if existing_count != 0:
                raise RuntimeError(
                    "Existing fact rows do not match the expected batch count. "
                    "Refusing to append to a potentially partial batch."
                )

            dimensions = _load_dimension_keys(cursor)

            cursor.execute(
                """
                CREATE TEMP TABLE staging_fact ON COMMIT DROP AS
                SELECT
                    source_record_id,
                    batch_key,
                    status_key,
                    transaction_type_key,
                    source_system_key,
                    source_amount,
                    bank_amount,
                    gateway_amount,
                    settlement_amount,
                    source_step,
                    settlement_step,
                    settlement_delay,
                    bank_transaction_id,
                    bank_status,
                    gateway_transaction_id,
                    gateway_status,
                    settlement_id,
                    settlement_status,
                    source_file,
                    ingestion_batch_id,
                    reconciled_at_utc
                FROM warehouse.fact_reconciliation
                WITH NO DATA
                """
            )

            copy_sql = (
                f"COPY staging_fact ({copy_columns}) FROM STDIN"
            )

            with cursor.copy(copy_sql) as copy:
                for record_batch in parquet_file.iter_batches(
                    batch_size=chunk_size,
                    use_threads=True,
                ):
                    records = record_batch.to_pylist()

                    for record in records:
                        copy.write_row(
                            _build_fact_row(
                                record,
                                batch_key,
                                manifest,
                                dimensions,
                            )
                        )

                    loaded_count += len(records)
                    chunks_processed += 1

            if loaded_count != expected_count:
                raise RuntimeError(
                    f"Loaded {loaded_count} staged records; "
                    f"expected {expected_count}."
                )

            cursor.execute("SELECT COUNT(*) FROM staging_fact")
            staged_count = cursor.fetchone()[0]

            if staged_count != expected_count:
                raise RuntimeError(
                    f"Staging table contains {staged_count} records; "
                    f"expected {expected_count}."
                )

            cursor.execute(
                f"""
                INSERT INTO warehouse.fact_reconciliation ({insert_columns})
                SELECT {select_columns}
                FROM staging_fact
                """
            )

            inserted_count = cursor.rowcount

            if inserted_count != expected_count:
                raise RuntimeError(
                    f"Inserted {inserted_count} records; "
                    f"expected {expected_count}."
                )

    return {
        "status": "SUCCESS",
        "batch_key": batch_key,
        "records_loaded": loaded_count,
        "chunks_processed": chunks_processed,
    }
