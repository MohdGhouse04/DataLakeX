"""DuckDB-powered cross-source financial reconciliation engine."""

from __future__ import annotations

import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb


RULE_VERSION = "1.0.0"

RECONCILIATION_STATUSES = {
    "MATCHED",
    "MISSING_BANK",
    "MISSING_GATEWAY",
    "AMOUNT_MISMATCH",
    "DELAYED_SETTLEMENT",
}


def _read_manifest(path: Path, description: str) -> dict:
    """Read and validate a successful batch manifest."""

    if not path.is_file():
        raise FileNotFoundError(f"{description} manifest not found: {path}")

    manifest = json.loads(path.read_text())

    if manifest.get("status") != "SUCCESS":
        raise ValueError(f"{description} batch is not marked SUCCESS")

    return manifest


def _validate_relation(
    con: duckdb.DuckDBPyConnection,
    relation_name: str,
    description: str,
) -> int:
    """Reject null identifiers, null amounts and duplicate source IDs."""

    result = con.execute(
        f"""
        SELECT
            COUNT(*) AS total,
            COUNT(DISTINCT source_record_id) AS unique_ids,
            COUNT(*) FILTER (
                WHERE source_record_id IS NULL
            ) AS null_ids,
            COUNT(*) FILTER (
                WHERE amount IS NULL
            ) AS null_amounts
        FROM {relation_name}
        """
    ).fetchone()

    total, unique_ids, null_ids, null_amounts = result

    if null_ids or null_amounts:
        raise ValueError(
            f"{description} contains null IDs or amounts"
        )

    if total != unique_ids:
        raise ValueError(
            f"{description} contains duplicate source_record_id values"
        )

    return total


def reconcile_financial_transactions(
    silver_batch_path: str,
    synthetic_feed_batch_path: str,
    output_root: str = "data/processed/gold/reconciliation",
    max_settlement_delay: int = 2,
) -> dict:
    """Reconcile Silver transactions against bank, gateway and settlement feeds."""

    silver_dir = Path(silver_batch_path)
    feed_root = Path(synthetic_feed_batch_path)

    if not silver_dir.is_dir():
        raise FileNotFoundError(f"Silver directory not found: {silver_dir}")

    if not feed_root.is_dir():
        raise FileNotFoundError(f"Synthetic feed directory not found: {feed_root}")

    if max_settlement_delay < 0:
        raise ValueError("max_settlement_delay cannot be negative")

    silver_manifest = _read_manifest(
        silver_dir.parent / "manifest.json",
        "Silver",
    )
    feed_manifest = _read_manifest(
        feed_root / "manifest.json",
        "Synthetic feed",
    )

    source_batch_id = silver_manifest["batch_id"]

    if feed_manifest.get("source_batch_id") != source_batch_id:
        raise ValueError("Silver and synthetic feed batch IDs do not match")

    if silver_manifest.get("source_sha256") is None:
        raise ValueError("Silver manifest is missing source SHA-256")

    silver_files = sorted(silver_dir.glob("part-*.parquet"))

    if not silver_files:
        raise ValueError("No Silver Parquet files found")

    feed_files = {}

    for feed_name in ("bank", "gateway", "settlement"):
        files = sorted((feed_root / feed_name).glob("part-*.parquet"))

        if not files:
            raise ValueError(f"No Parquet files found for {feed_name}")

        feed_files[feed_name] = files

    output_base = Path(output_root)
    output_base.mkdir(parents=True, exist_ok=True)

    target = output_base / f"batch_id={source_batch_id}"

    if target.exists():
        existing_path = target / "manifest.json"

        if existing_path.is_file():
            existing = json.loads(existing_path.read_text())

            if (
                existing.get("status") == "SUCCESS"
                and existing.get("source_batch_id") == source_batch_id
                and existing.get("rule_version") == RULE_VERSION
                and existing.get("max_settlement_delay") == max_settlement_delay
            ):
                return {
                    **existing,
                    "output_directory": str(target),
                    "status": "SKIPPED_ALREADY_RECONCILED",
                }

        raise FileExistsError(f"Existing incomplete reconciliation batch: {target}")

    temp = output_base / f".tmp-{uuid.uuid4().hex}"
    temp.mkdir(parents=True)

    con = duckdb.connect()
    run_id = str(uuid.uuid4())
    reconciled_at = datetime.now(timezone.utc).isoformat()

    try:
        con.execute("SET preserve_insertion_order = false")

        con.read_parquet([str(path) for path in silver_files]).create_view(
            "silver_all"
        )

        for feed_name, files in feed_files.items():
            con.read_parquet([str(path) for path in files]).create_view(
                f"{feed_name}_feed"
            )

        # Select only eligible payment and transfer transactions.
        con.execute(
            """
            CREATE TEMP TABLE source_transactions AS
            SELECT
                source_record_id,
                type AS source_type,
                amount AS source_amount,
                step AS source_step,
                source_system,
                source_file,
                ingestion_batch_id
            FROM silver_all
            WHERE type IN ('PAYMENT', 'TRANSFER')
            """
        )

        source_count = con.execute(
            "SELECT COUNT(*) FROM source_transactions"
        ).fetchone()[0]

        if source_count == 0:
            raise ValueError("No eligible PAYMENT or TRANSFER transactions found")

        source_unique = con.execute(
            """
            SELECT COUNT(DISTINCT source_record_id)
            FROM source_transactions
            """
        ).fetchone()[0]

        if source_count != source_unique:
            raise ValueError("Duplicate source transaction IDs detected")

        expected_source_count = feed_manifest["total_reconcilable_records"]

        if source_count != expected_source_count:
            raise ValueError(
                "Eligible Silver transaction count does not match feed manifest"
            )

        # Validate every external feed before joining.
        actual_feed_counts = {}

        for feed_name in ("bank", "gateway", "settlement"):
            actual_count = _validate_relation(
                con,
                f"{feed_name}_feed",
                feed_name,
            )

            expected_count = feed_manifest["feed_record_counts"][feed_name]

            if actual_count != expected_count:
                raise ValueError(
                    f"{feed_name} count does not match synthetic feed manifest"
                )

            actual_feed_counts[feed_name] = actual_count

            # External records must belong to this Silver batch.
            orphan_count = con.execute(
                f"""
                SELECT COUNT(*)
                FROM {feed_name}_feed external_record
                LEFT JOIN source_transactions source
                    ON external_record.source_record_id = source.source_record_id
                WHERE source.source_record_id IS NULL
                """
            ).fetchone()[0]

            if orphan_count:
                raise ValueError(
                    f"{feed_name} contains {orphan_count} orphan records"
                )

        # Settlement is expected for every eligible transaction.
        missing_settlements = con.execute(
            """
            SELECT COUNT(*)
            FROM source_transactions source
            LEFT JOIN settlement_feed settlement
                ON source.source_record_id = settlement.source_record_id
            WHERE settlement.settlement_id IS NULL
            """
        ).fetchone()[0]

        if missing_settlements:
            raise ValueError(
                f"Unexpected missing settlement records: {missing_settlements}"
            )

        # Join all systems and independently derive reconciliation status.
        con.execute(
            """
            CREATE TEMP TABLE reconciliation_results AS
            SELECT
                source.source_record_id,
                source.source_type,
                source.source_amount,
                source.source_step,

                bank.bank_transaction_id,
                bank.amount AS bank_amount,
                bank.status AS bank_status,

                gateway.gateway_transaction_id,
                gateway.amount AS gateway_amount,
                gateway.status AS gateway_status,

                settlement.settlement_id,
                settlement.amount AS settlement_amount,
                settlement.status AS settlement_status,
                settlement.settlement_step,

                settlement.settlement_step - source.source_step
                    AS settlement_delay,

                CASE
                    WHEN bank.bank_transaction_id IS NULL
                        THEN 'MISSING_BANK'

                    WHEN gateway.gateway_transaction_id IS NULL
                        THEN 'MISSING_GATEWAY'

                    WHEN ROUND(CAST(source.source_amount AS DECIMAL(18, 2)), 2)
                        != ROUND(CAST(bank.amount AS DECIMAL(18, 2)), 2)
                      OR ROUND(CAST(source.source_amount AS DECIMAL(18, 2)), 2)
                        != ROUND(CAST(gateway.amount AS DECIMAL(18, 2)), 2)
                      OR ROUND(CAST(source.source_amount AS DECIMAL(18, 2)), 2)
                        != ROUND(CAST(settlement.amount AS DECIMAL(18, 2)), 2)
                        THEN 'AMOUNT_MISMATCH'

                    WHEN settlement.settlement_step - source.source_step
                        > ?
                        THEN 'DELAYED_SETTLEMENT'

                    ELSE 'MATCHED'
                END AS reconciliation_status,

                source.source_system,
                source.source_file,
                source.ingestion_batch_id,
                ? AS source_batch_id,
                ? AS reconciliation_run_id,
                CAST(? AS TIMESTAMPTZ) AS reconciled_at_utc

            FROM source_transactions source

            LEFT JOIN bank_feed bank
                ON source.source_record_id = bank.source_record_id

            LEFT JOIN gateway_feed gateway
                ON source.source_record_id = gateway.source_record_id

            LEFT JOIN settlement_feed settlement
                ON source.source_record_id = settlement.source_record_id
            """,
            [
                max_settlement_delay,
                source_batch_id,
                run_id,
                reconciled_at,
            ],
        )

        result_count = con.execute(
            "SELECT COUNT(*) FROM reconciliation_results"
        ).fetchone()[0]

        if result_count != source_count:
            raise ValueError(
                "Reconciliation result count does not match source count"
            )

        status_rows = con.execute(
            """
            SELECT reconciliation_status, COUNT(*) AS record_count
            FROM reconciliation_results
            GROUP BY reconciliation_status
            ORDER BY reconciliation_status
            """
        ).fetchall()

        status_counts = {
            status: count for status, count in status_rows
        }

        unexpected_statuses = set(status_counts) - RECONCILIATION_STATUSES

        if unexpected_statuses:
            raise ValueError(
                f"Unexpected reconciliation statuses: {unexpected_statuses}"
            )

        result_file = temp / "reconciliation.parquet"

        result_file_sql = str(result_file).replace("'", "''")

        con.execute(
            f"""
            COPY reconciliation_results
            TO '{result_file_sql}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)
            """
        )

        manifest = {
            "source_batch_id": source_batch_id,
            "source_sha256": silver_manifest["source_sha256"],
            "source_layer": "SILVER",
            "target_layer": "GOLD_RECONCILIATION",
            "run_id": run_id,
            "rule_version": RULE_VERSION,
            "max_settlement_delay": max_settlement_delay,
            "reconciled_at_utc": reconciled_at,
            "total_source_records": source_count,
            "total_reconciled_records": result_count,
            "feed_record_counts": actual_feed_counts,
            "status_counts": status_counts,
            "output_format": "parquet",
            "compression": "zstd",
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

    finally:
        con.close()
