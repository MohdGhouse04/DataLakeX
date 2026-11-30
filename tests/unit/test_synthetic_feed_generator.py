import json

import pandas as pd
import pytest

from datalakex.ingestion.synthetic_feed_generator import (
    _assign_scenarios,
    _build_external_feeds,
    generate_synthetic_feeds,
)
import numpy as np


def test_scenario_assignment_is_deterministic():
    first = _assign_scenarios(1000, np.random.default_rng(42))
    second = _assign_scenarios(1000, np.random.default_rng(42))

    assert np.array_equal(first, second)


def test_external_feed_scenario_behavior():
    source = pd.DataFrame({
        "source_record_id": ["r1", "r2", "r3", "r4", "r5"],
        "type": ["PAYMENT"] * 5,
        "amount": [100.0, 200.0, 300.0, 400.0, 500.0],
        "step": [1, 2, 3, 4, 5],
    })

    scenarios = np.array([
        "MATCHED",
        "MISSING_BANK",
        "MISSING_GATEWAY",
        "AMOUNT_MISMATCH",
        "DELAYED_SETTLEMENT",
    ])

    feeds = _build_external_feeds(source, scenarios)

    assert len(feeds["bank"]) == 4
    assert len(feeds["gateway"]) == 4
    assert len(feeds["settlement"]) == 5

    assert "r2" not in feeds["bank"]["source_record_id"].values
    assert "r3" not in feeds["gateway"]["source_record_id"].values

    mismatch = feeds["bank"].loc[
        feeds["bank"]["source_record_id"] == "r4"
    ]
    assert mismatch.iloc[0]["amount"] == 401.0

    delayed = feeds["settlement"].loc[
        feeds["settlement"]["source_record_id"] == "r5"
    ]
    assert delayed.iloc[0]["settlement_step"] == 15


@pytest.fixture
def silver_batch(tmp_path):
    batch_dir = tmp_path / "silver" / "batch_id=test-batch"
    silver_dir = batch_dir / "silver"
    silver_dir.mkdir(parents=True)

    records = pd.DataFrame({
        "source_record_id": [f"record-{i:03d}" for i in range(100)],
        "type": ["PAYMENT", "TRANSFER", "CASH_IN", "CASH_OUT"] * 25,
        "amount": [100.0 + i for i in range(100)],
        "step": [i + 1 for i in range(100)],
    })

    records.to_parquet(silver_dir / "part-00001.parquet", index=False)

    manifest = {
        "batch_id": "test-batch",
        "total_records": 100,
        "status": "SUCCESS",
    }

    (batch_dir / "manifest.json").write_text(json.dumps(manifest))

    return silver_dir


def test_synthetic_feed_generation(silver_batch, tmp_path):
    result = generate_synthetic_feeds(
        silver_batch_path=str(silver_batch),
        output_root=str(tmp_path / "feeds"),
        batch_size=20,
        random_seed=42,
    )

    target = tmp_path / "feeds" / "batch_id=test-batch"

    assert result["status"] == "SUCCESS"
    assert result["total_silver_records_scanned"] == 100
    assert result["total_reconcilable_records"] == 50
    assert sum(result["scenario_counts"].values()) == 50

    for feed_name in ("bank", "gateway", "settlement"):
        files = list((target / feed_name).glob("*.parquet"))
        assert files

        data = pd.concat(
            [pd.read_parquet(file) for file in files],
            ignore_index=True,
        )
        assert data["source_record_id"].is_unique


def test_synthetic_feed_generation_idempotency(silver_batch, tmp_path):
    output_root = str(tmp_path / "feeds")

    generate_synthetic_feeds(
        str(silver_batch),
        output_root=output_root,
        batch_size=20,
        random_seed=42,
    )

    second = generate_synthetic_feeds(
        str(silver_batch),
        output_root=output_root,
        batch_size=20,
        random_seed=42,
    )

    assert second["status"] == "SKIPPED_ALREADY_GENERATED"


def test_invalid_batch_size(silver_batch, tmp_path):
    with pytest.raises(ValueError, match="batch_size"):
        generate_synthetic_feeds(
            str(silver_batch),
            output_root=str(tmp_path / "feeds"),
            batch_size=0,
        )
