"""Unit tests for the DuckDB financial reconciliation engine."""

import json

import pandas as pd
import pytest

from datalakex.processing.reconciliation_engine import (
    reconcile_financial_transactions,
)


@pytest.fixture
def reconciliation_data(tmp_path):
    batch_id = "test-batch"

    silver_dir = (
        tmp_path / "silver" / "paysim"
        / f"batch_id={batch_id}" / "silver"
    )
    silver_dir.mkdir(parents=True)

    feed_root = tmp_path / "feeds" / f"batch_id={batch_id}"

    for feed in ("bank", "gateway", "settlement"):
        (feed_root / feed).mkdir(parents=True)

    source = pd.DataFrame({
        "source_record_id": ["r1", "r2", "r3", "r4", "r5"],
        "type": ["PAYMENT", "TRANSFER", "PAYMENT", "TRANSFER", "PAYMENT"],
        "amount": [100.0, 200.0, 300.0, 400.0, 500.0],
        "step": [1, 2, 3, 4, 5],
        "source_system": ["paysim"] * 5,
        "source_file": ["sample.csv"] * 5,
        "ingestion_batch_id": [batch_id] * 5,
    })

    source.to_parquet(silver_dir / "part-00001.parquet", index=False)

    (silver_dir.parent / "manifest.json").write_text(json.dumps({
        "batch_id": batch_id,
        "source_sha256": "test-sha256",
        "total_records": 5,
        "status": "SUCCESS",
    }))

    scenarios = [
        "MATCHED",
        "MISSING_BANK",
        "MISSING_GATEWAY",
        "AMOUNT_MISMATCH",
        "DELAYED_SETTLEMENT",
    ]

    bank_rows = []
    gateway_rows = []
    settlement_rows = []

    for i, row in source.iterrows():
        record_id = row["source_record_id"]
        amount = row["amount"]
        step = row["step"]
        scenario = scenarios[i]

        if scenario != "MISSING_BANK":
            bank_rows.append({
                "bank_transaction_id": f"BANK-{record_id}",
                "source_record_id": record_id,
                "amount": amount + (1.0 if scenario == "AMOUNT_MISMATCH" else 0.0),
                "status": "POSTED",
                "event_step": step,
                "scenario": scenario,
                "batch_id": batch_id,
            })

        if scenario != "MISSING_GATEWAY":
            gateway_rows.append({
                "gateway_transaction_id": f"GATEWAY-{record_id}",
                "source_record_id": record_id,
                "amount": amount,
                "status": "SUCCESS",
                "event_step": step,
                "scenario": scenario,
                "batch_id": batch_id,
            })

        settlement_rows.append({
            "settlement_id": f"SETTLEMENT-{record_id}",
            "source_record_id": record_id,
            "amount": amount,
            "status": "SETTLED",
            "settlement_step": step + (
                10 if scenario == "DELAYED_SETTLEMENT" else 1
            ),
            "scenario": scenario,
            "batch_id": batch_id,
        })

    feed_frames = {
        "bank": pd.DataFrame(bank_rows),
        "gateway": pd.DataFrame(gateway_rows),
        "settlement": pd.DataFrame(settlement_rows),
    }

    for feed_name, frame in feed_frames.items():
        frame.to_parquet(
            feed_root / feed_name / "part-00001.parquet",
            index=False,
        )

    (feed_root / "manifest.json").write_text(json.dumps({
        "source_batch_id": batch_id,
        "total_reconcilable_records": 5,
        "feed_record_counts": {
            name: len(frame) for name, frame in feed_frames.items()
        },
        "status": "SUCCESS",
    }))

    return {
        "silver_dir": silver_dir,
        "feed_root": feed_root,
        "feed_frames": feed_frames,
        "output_root": tmp_path / "output",
    }


def run_reconciliation(data):
    return reconcile_financial_transactions(
        silver_batch_path=str(data["silver_dir"]),
        synthetic_feed_batch_path=str(data["feed_root"]),
        output_root=str(data["output_root"]),
    )


def test_reconciliation_classifies_all_five_scenarios(reconciliation_data):
    result = run_reconciliation(reconciliation_data)

    assert result["status"] == "SUCCESS"
    assert result["total_source_records"] == 5
    assert result["total_reconciled_records"] == 5

    expected = {
        "MATCHED": 1,
        "MISSING_BANK": 1,
        "MISSING_GATEWAY": 1,
        "AMOUNT_MISMATCH": 1,
        "DELAYED_SETTLEMENT": 1,
    }

    assert result["status_counts"] == expected

    output_file = (
        reconciliation_data["output_root"]
        / "batch_id=test-batch"
        / "reconciliation.parquet"
    )
    output = pd.read_parquet(output_file)

    actual = dict(zip(
        output["source_record_id"],
        output["reconciliation_status"],
    ))

    assert actual == {
        "r1": "MATCHED",
        "r2": "MISSING_BANK",
        "r3": "MISSING_GATEWAY",
        "r4": "AMOUNT_MISMATCH",
        "r5": "DELAYED_SETTLEMENT",
    }


def test_reconciliation_is_idempotent(reconciliation_data):
    first = run_reconciliation(reconciliation_data)
    second = run_reconciliation(reconciliation_data)

    assert first["status"] == "SUCCESS"
    assert second["status"] == "SKIPPED_ALREADY_RECONCILED"


def test_duplicate_external_records_are_rejected(reconciliation_data):
    bank_file = (
        reconciliation_data["feed_root"]
        / "bank" / "part-00001.parquet"
    )
    bank = pd.read_parquet(bank_file)

    duplicated = pd.concat(
        [bank, bank.iloc[[0]]],
        ignore_index=True,
    )
    duplicated.to_parquet(bank_file, index=False)

    with pytest.raises(ValueError, match="duplicate source_record_id"):
        run_reconciliation(reconciliation_data)


def test_orphan_external_records_are_rejected(reconciliation_data):
    bank_file = (
        reconciliation_data["feed_root"]
        / "bank" / "part-00001.parquet"
    )
    bank = pd.read_parquet(bank_file)

    orphan = bank.iloc[[0]].copy()
    orphan["source_record_id"] = "unknown-record"
    orphan["bank_transaction_id"] = "BANK-unknown-record"

    pd.concat([bank, orphan], ignore_index=True).to_parquet(
        bank_file,
        index=False,
    )

    manifest_path = reconciliation_data["feed_root"] / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["feed_record_counts"]["bank"] += 1
    manifest_path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="orphan records"):
        run_reconciliation(reconciliation_data)


def test_mismatched_batch_ids_are_rejected(reconciliation_data):
    manifest_path = reconciliation_data["feed_root"] / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["source_batch_id"] = "different-batch"
    manifest_path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="batch IDs do not match"):
        run_reconciliation(reconciliation_data)


def test_negative_settlement_delay_limit_is_rejected(reconciliation_data):
    with pytest.raises(ValueError, match="cannot be negative"):
        reconcile_financial_transactions(
            silver_batch_path=str(reconciliation_data["silver_dir"]),
            synthetic_feed_batch_path=str(reconciliation_data["feed_root"]),
            output_root=str(reconciliation_data["output_root"]),
            max_settlement_delay=-1,
        )
