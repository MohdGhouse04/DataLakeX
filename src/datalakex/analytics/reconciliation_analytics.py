"""Analytics transformations for financial reconciliation Gold datasets."""

from __future__ import annotations

import hashlib
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb


RULE_VERSION = "1.0.0"

EXPECTED_STATUSES = {
    "MATCHED",
    "MISSING_BANK",
    "MISSING_GATEWAY",
    "AMOUNT_MISMATCH",
    "DELAYED_SETTLEMENT",
}


def calculate_sha256(file_path: Path) -> str:
    """Calculate a file's SHA-256 checksum using streaming reads."""

    checksum = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(8 * 1024 * 1024), b""):
            checksum.update(chunk)

    return checksum.hexdigest()


def _sql_literal(value: str) -> str:
    """Safely escape a string for use as a SQL string literal."""

    return "'" + value.replace("'", "''") + "'"


def _read_json(path: Path, description: str) -> dict:
    """Read and validate a JSON manifest."""

    try:
        with path.open(encoding="utf-8") as file:
            data = json.load(file)
    except (json.JSONDecodeError, OSError) as exc:
        raise ValueError(f"Unable to read valid {description}: {path}") from exc

    if not isinstance(data, dict):
        raise ValueError(f"{description} must contain a JSON object")

    return data


def _validate_existing_output(
    output_dir: Path,
    source_batch_id: str,
    reconciliation_run_id: str,
    source_sha256: str,
) -> bool:
    """Verify an existing analytics artifact before skipping a rerun."""

    manifest_path = output_dir / "manifest.json"
    parquet_path = output_dir / "reconciliation_summary.parquet"

    if not manifest_path.is_file() or not parquet_path.is_file():
        return False

    manifest = _read_json(manifest_path, "analytics manifest")

    if (
        manifest.get("status") != "SUCCESS"
        or manifest.get("source_batch_id") != source_batch_id
        or manifest.get("reconciliation_run_id") != reconciliation_run_id
        or manifest.get("rule_version") != RULE_VERSION
        or manifest.get("source_parquet_sha256") != source_sha256
    ):
        return False

    expected_output_sha256 = manifest.get("output_sha256")

    if not expected_output_sha256:
        return False

    if calculate_sha256(parquet_path) != expected_output_sha256:
        return False

    con = duckdb.connect()
    try:
        row_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [str(parquet_path.resolve())],
        ).fetchone()[0]
    finally:
        con.close()

    return row_count == manifest.get("summary_rows") and row_count > 0


def build_reconciliation_analytics(
    gold_batch_path: str | Path,
    output_root: str | Path = "data/processed/analytics/reconciliation",
) -> dict:
    """Build a validated status-level financial reconciliation dataset."""

    gold_path = Path(gold_batch_path)
    output_root = Path(output_root)

    if not gold_path.is_dir():
        raise FileNotFoundError(f"Gold batch directory not found: {gold_path}")

    manifest_path = gold_path / "manifest.json"
    parquet_path = gold_path / "reconciliation.parquet"

    if not manifest_path.is_file() or not parquet_path.is_file():
        raise FileNotFoundError(
            "Gold manifest or reconciliation Parquet file is missing"
        )

    gold_manifest = _read_json(manifest_path, "Gold manifest")

    if gold_manifest.get("status") != "SUCCESS":
        raise ValueError("Gold reconciliation batch is not successful")

    source_batch_id = gold_manifest.get("source_batch_id")
    reconciliation_run_id = gold_manifest.get("run_id")

    if not isinstance(source_batch_id, str) or not source_batch_id.strip():
        raise ValueError("Gold manifest is missing a valid source batch ID")

    if not isinstance(reconciliation_run_id, str) or not reconciliation_run_id.strip():
        raise ValueError("Gold manifest is missing a valid reconciliation run ID")

    source_batch_id = source_batch_id.strip()
    reconciliation_run_id = reconciliation_run_id.strip()

    source_sha256 = calculate_sha256(parquet_path)

    output_dir = output_root / f"batch_id={source_batch_id}"

    if output_dir.exists():
        if _validate_existing_output(
            output_dir,
            source_batch_id,
            reconciliation_run_id,
            source_sha256,
        ):
            return {
                "status": "SKIPPED_ALREADY_ANALYZED",
                "output_directory": str(output_dir),
                "source_batch_id": source_batch_id,
                "reconciliation_run_id": reconciliation_run_id,
            }

        raise FileExistsError(
            "Analytics output already exists but failed integrity or "
            f"lineage verification: {output_dir}"
        )

    output_root.mkdir(parents=True, exist_ok=True)

    temp_dir = output_root / f".tmp-{uuid.uuid4().hex}"
    temp_dir.mkdir()

    con = duckdb.connect()

    try:
        escaped_path = str(parquet_path.resolve()).replace("'", "''")
        source_relation = f"read_parquet('{escaped_path}')"

        total_records = con.execute(
            f"SELECT COUNT(*) FROM {source_relation}"
        ).fetchone()[0]

        if total_records == 0:
            raise ValueError("Gold reconciliation dataset is empty")

        invalid_ids = con.execute(
            f"""
            SELECT COUNT(*)
            FROM {source_relation}
            WHERE source_record_id IS NULL
               OR TRIM(source_record_id) = ''
            """
        ).fetchone()[0]

        duplicate_ids = con.execute(
            f"""
            SELECT COUNT(*) - COUNT(DISTINCT source_record_id)
            FROM {source_relation}
            """
        ).fetchone()[0]

        if invalid_ids > 0:
            raise ValueError(
                f"Gold dataset contains {invalid_ids} null or blank source record IDs"
            )

        if duplicate_ids > 0:
            raise ValueError(
                f"Gold dataset contains {duplicate_ids} duplicate source record IDs"
            )

        actual_batch_ids = con.execute(
            f"""
            SELECT
                COUNT(DISTINCT source_batch_id),
                COUNT(*) FILTER (
                    WHERE source_batch_id IS NULL
                       OR source_batch_id <> ?
                )
            FROM {source_relation}
            """,
            [source_batch_id],
        ).fetchone()

        if actual_batch_ids != (1, 0):
            raise ValueError("Gold records contain inconsistent source batch IDs")

        actual_run_ids = con.execute(
            f"""
            SELECT
                COUNT(DISTINCT reconciliation_run_id),
                COUNT(*) FILTER (
                    WHERE reconciliation_run_id IS NULL
                       OR reconciliation_run_id <> ?
                )
            FROM {source_relation}
            """,
            [reconciliation_run_id],
        ).fetchone()

        if actual_run_ids != (1, 0):
            raise ValueError(
                "Gold records contain inconsistent reconciliation run IDs"
            )

        invalid_amounts = con.execute(
            f"""
            SELECT COUNT(*)
            FROM {source_relation}
            WHERE source_amount IS NULL
               OR NOT isfinite(source_amount)
               OR source_amount < 0
            """
        ).fetchone()[0]

        if invalid_amounts > 0:
            raise ValueError(
                f"Gold dataset contains {invalid_amounts} invalid source amounts"
            )

        statuses = {
            row[0]
            for row in con.execute(
                f"""
                SELECT DISTINCT reconciliation_status
                FROM {source_relation}
                """
            ).fetchall()
        }

        if (
            None in statuses
            or "" in statuses
            or not statuses
            or not statuses.issubset(EXPECTED_STATUSES)
        ):
            raise ValueError(
                f"Unexpected or missing reconciliation statuses: {statuses}"
            )

        summary_path = (temp_dir / "reconciliation_summary.parquet").resolve()
        escaped_summary_path = str(summary_path).replace("'", "''")

        batch_literal = _sql_literal(source_batch_id)
        run_literal = _sql_literal(reconciliation_run_id)

        con.execute(
            f"""
            COPY (
                WITH totals AS (
                    SELECT
                        COUNT(*) AS total_transactions,
                        SUM(source_amount) AS total_source_amount
                    FROM {source_relation}
                ),
                grouped AS (
                    SELECT
                        reconciliation_status,
                        COUNT(*) AS transaction_count,
                        SUM(source_amount) AS total_source_amount,
                        AVG(source_amount) AS average_transaction_amount,
                        MIN(source_amount) AS minimum_transaction_amount,
                        MAX(source_amount) AS maximum_transaction_amount
                    FROM {source_relation}
                    GROUP BY reconciliation_status
                )
                SELECT
                    grouped.reconciliation_status,
                    grouped.transaction_count,
                    ROUND(
                        grouped.transaction_count * 100.0 /
                        totals.total_transactions, 2
                    ) AS transaction_percentage,
                    ROUND(grouped.total_source_amount, 2)
                        AS total_source_amount,
                    ROUND(grouped.average_transaction_amount, 2)
                        AS average_transaction_amount,
                    ROUND(grouped.minimum_transaction_amount, 2)
                        AS minimum_transaction_amount,
                    ROUND(grouped.maximum_transaction_amount, 2)
                        AS maximum_transaction_amount,
                    ROUND(
                        CASE
                            WHEN grouped.reconciliation_status <> 'MATCHED'
                            THEN grouped.total_source_amount
                            ELSE 0
                        END, 2
                    ) AS exception_amount,
                    totals.total_transactions,
                    ROUND(totals.total_source_amount, 2)
                        AS overall_source_amount,
                    {batch_literal} AS source_batch_id,
                    {run_literal} AS reconciliation_run_id
                FROM grouped
                CROSS JOIN totals
                ORDER BY grouped.transaction_count DESC
            )
            TO '{escaped_summary_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD)
            """
        )

        summary_rows = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{escaped_summary_path}')"
        ).fetchone()[0]

        if summary_rows != len(statuses):
            raise RuntimeError(
                "Analytics summary row count does not match status count"
            )

        output_sha256 = calculate_sha256(summary_path)

        analytics_manifest = {
            "source_layer": "GOLD_RECONCILIATION",
            "target_layer": "ANALYTICS",
            "source_batch_id": source_batch_id,
            "reconciliation_run_id": reconciliation_run_id,
            "rule_version": RULE_VERSION,
            "source_parquet_sha256": source_sha256,
            "output_sha256": output_sha256,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_source_records": total_records,
            "summary_rows": summary_rows,
            "output_file": "reconciliation_summary.parquet",
            "output_format": "parquet",
            "compression": "zstd",
            "status": "SUCCESS",
        }

        with (temp_dir / "manifest.json").open("w", encoding="utf-8") as file:
            json.dump(analytics_manifest, file, indent=2)

        temp_dir.rename(output_dir)

        return {
            **analytics_manifest,
            "output_directory": str(output_dir),
        }

    except Exception:
        if temp_dir.exists():
            shutil.rmtree(temp_dir)
        raise

    finally:
        con.close()
