"""Generate deterministic synthetic financial-system feeds from Silver data."""

from __future__ import annotations

import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq


SCENARIO_RATES = {
    "MATCHED": 0.95,
    "MISSING_BANK": 0.02,
    "MISSING_GATEWAY": 0.01,
    "AMOUNT_MISMATCH": 0.01,
    "DELAYED_SETTLEMENT": 0.01,
}

REQUIRED_SOURCE_COLUMNS = {
    "source_record_id",
    "type",
    "amount",
    "step",
}


def _assign_scenarios(
    record_count: int,
    rng: np.random.Generator,
) -> np.ndarray:
    """Assign mutually exclusive scenarios using configured proportions."""

    labels = np.array(list(SCENARIO_RATES))
    probabilities = np.array(list(SCENARIO_RATES.values()))

    scenarios = rng.choice(
        labels,
        size=record_count,
        p=probabilities,
    )

    return scenarios


def _build_external_feeds(
    source: pd.DataFrame,
    scenarios: np.ndarray,
) -> dict[str, pd.DataFrame]:
    """Build bank, gateway and settlement records for one source chunk."""

    records = source.reset_index(drop=True).copy()
    records["scenario"] = scenarios

    source_ids = records["source_record_id"].astype(str)
    amounts = records["amount"].astype("float64").round(2)
    steps = records["step"].astype("int64")

    bank_mask = records["scenario"] != "MISSING_BANK"
    gateway_mask = records["scenario"] != "MISSING_GATEWAY"

    mismatch_mask = records["scenario"] == "AMOUNT_MISMATCH"
    delayed_mask = records["scenario"] == "DELAYED_SETTLEMENT"

    bank_amounts = amounts.copy()
    bank_amounts.loc[mismatch_mask] += 1.00

    bank = pd.DataFrame(
        {
            "bank_transaction_id": "BANK-" + source_ids,
            "source_record_id": source_ids,
            "amount": bank_amounts,
            "status": "POSTED",
            "event_step": steps,
            "scenario": records["scenario"],
        }
    )

    gateway = pd.DataFrame(
        {
            "gateway_transaction_id": "GATEWAY-" + source_ids,
            "source_record_id": source_ids,
            "amount": amounts,
            "status": "SUCCESS",
            "event_step": steps,
            "scenario": records["scenario"],
        }
    )

    settlement = pd.DataFrame(
        {
            "settlement_id": "SETTLEMENT-" + source_ids,
            "source_record_id": source_ids,
            "amount": amounts,
            "status": "SETTLED",
            "settlement_step": steps + 1,
            "scenario": records["scenario"],
        }
    )

    settlement.loc[delayed_mask, "settlement_step"] = (
        steps.loc[delayed_mask] + 10
    )

    return {
        "bank": bank.loc[bank_mask].reset_index(drop=True),
        "gateway": gateway.loc[gateway_mask].reset_index(drop=True),
        "settlement": settlement.reset_index(drop=True),
    }


def generate_synthetic_feeds(
    silver_batch_path: str,
    output_root: str = "data/processed/synthetic_feeds",
    batch_size: int = 200_000,
    random_seed: int = 42,
) -> dict:
    """Generate deterministic bank, gateway and settlement Parquet feeds."""

    source_dir = Path(silver_batch_path)

    if not source_dir.is_dir():
        raise FileNotFoundError(f"Silver batch not found: {source_dir}")

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    manifest_path = source_dir.parent / "manifest.json"

    if not manifest_path.is_file():
        raise FileNotFoundError("Silver manifest not found")

    silver_manifest = json.loads(manifest_path.read_text())

    if silver_manifest.get("status") != "SUCCESS":
        raise ValueError("Silver batch is not marked SUCCESS")

    parquet_files = sorted(source_dir.glob("part-*.parquet"))

    if not parquet_files:
        raise ValueError("No Silver Parquet files found")

    source_batch_id = silver_manifest["batch_id"]
    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)

    target = root / f"batch_id={source_batch_id}"

    if target.exists():
        existing_manifest = target / "manifest.json"

        if existing_manifest.is_file():
            existing = json.loads(existing_manifest.read_text())

            if (
                existing.get("status") == "SUCCESS"
                and existing.get("source_batch_id") == source_batch_id
                and existing.get("random_seed") == random_seed
                and existing.get("batch_size") == batch_size
            ):
                return {
                    **existing,
                    "output_directory": str(target),
                    "status": "SKIPPED_ALREADY_GENERATED",
                }

        raise FileExistsError(f"Existing incomplete feed batch: {target}")

    temp = root / f".tmp-{uuid.uuid4().hex}"

    for feed_name in ("bank", "gateway", "settlement"):
        (temp / feed_name).mkdir(parents=True)

    rng = np.random.default_rng(random_seed)

    total_source_records = 0
    total_reconcilable_records = 0

    scenario_counts = {name: 0 for name in SCENARIO_RATES}

    feed_counts = {
        "bank": 0,
        "gateway": 0,
        "settlement": 0,
    }

    part_counts = {
        "bank": 0,
        "gateway": 0,
        "settlement": 0,
    }

    try:
        for parquet_file in parquet_files:
            parquet = pq.ParquetFile(parquet_file)

            for record_batch in parquet.iter_batches(batch_size=batch_size):
                chunk = record_batch.to_pandas()
                total_source_records += len(chunk)

                missing_columns = REQUIRED_SOURCE_COLUMNS - set(chunk.columns)

                if missing_columns:
                    raise ValueError(
                        "Silver schema missing columns: "
                        + ", ".join(sorted(missing_columns))
                    )

                source = chunk[
                    chunk["type"].isin(["PAYMENT", "TRANSFER"])
                ][
                    ["source_record_id", "type", "amount", "step"]
                ].copy()

                if source.empty:
                    continue

                if source["source_record_id"].isna().any():
                    raise ValueError("Source record IDs cannot be null")

                if source["source_record_id"].duplicated().any():
                    raise ValueError("Duplicate source record IDs in chunk")

                if (
                    not np.isfinite(source["amount"].to_numpy(dtype="float64")).all()
                    or (source["amount"] < 0).any()
                ):
                    raise ValueError("Invalid source transaction amount")

                if (source["step"] <= 0).any():
                    raise ValueError("Invalid source transaction step")

                scenarios = _assign_scenarios(len(source), rng)

                unique, counts = np.unique(scenarios, return_counts=True)

                for name, count in zip(unique, counts):
                    scenario_counts[str(name)] += int(count)

                feeds = _build_external_feeds(source, scenarios)

                total_reconcilable_records += len(source)

                for feed_name, frame in feeds.items():
                    if frame.empty:
                        continue

                    part_counts[feed_name] += 1
                    feed_counts[feed_name] += len(frame)

                    output_file = (
                        temp
                        / feed_name
                        / f"part-{part_counts[feed_name]:05d}.parquet"
                    )

                    frame.to_parquet(
                        output_file,
                        engine="pyarrow",
                        compression="snappy",
                        index=False,
                    )

        expected_source_records = silver_manifest["total_records"]

        if total_source_records != expected_source_records:
            raise ValueError(
                "Silver record count does not match its manifest"
            )

        expected_reconcilable = sum(
            scenario_counts.values()
        )

        if total_reconcilable_records != expected_reconcilable:
            raise ValueError("Scenario count validation failed")

        manifest = {
            "source_batch_id": source_batch_id,
            "source_layer": "SILVER",
            "target_layer": "SYNTHETIC_EXTERNAL_FEEDS",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "random_seed": random_seed,
            "batch_size": batch_size,
            "total_silver_records_scanned": total_source_records,
            "total_reconcilable_records": total_reconcilable_records,
            "scenario_rates": SCENARIO_RATES,
            "scenario_counts": scenario_counts,
            "feed_record_counts": feed_counts,
            "feed_part_counts": part_counts,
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
