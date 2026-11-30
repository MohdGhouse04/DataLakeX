"""Reliable, chunk-based CSV ingestion into the DataLakeX Bronze layer."""

import hashlib
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


def calculate_sha256(file_path: Path) -> str:
    """Calculate a file's SHA-256 checksum without loading it into memory."""
    digest = hashlib.sha256()

    with file_path.open("rb") as file:
        for block in iter(lambda: file.read(8 * 1024 * 1024), b""):
            digest.update(block)

    return digest.hexdigest()


def ingest_csv_to_bronze(
    source_path: str,
    output_root: str = "data/processed/bronze/paysim",
    source_system: str = "paysim",
    chunksize: int = 200_000,
    force: bool = False,
) -> dict:
    """Ingest a CSV into immutable, metadata-enriched Parquet batch files."""

    source = Path(source_path)

    if not source.is_file():
        raise FileNotFoundError(f"Source dataset not found: {source}")

    if chunksize <= 0:
        raise ValueError("chunksize must be greater than zero")

    if not source_system.strip():
        raise ValueError("source_system cannot be empty")

    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)

    source_checksum = calculate_sha256(source)
    batch_id = source_checksum[:32]
    batch_dir = root / f"batch_id={batch_id}"

    # A successful batch for this exact source file already exists.
    if batch_dir.exists():
        manifest_path = batch_dir / "manifest.json"

        if manifest_path.is_file():
            existing = json.loads(manifest_path.read_text())

            if (
                existing.get("status") == "SUCCESS"
                and existing.get("source_sha256") == source_checksum
                and existing.get("source_system") == source_system
            ):
                if not force:
                    return {
                        **existing,
                        "output_directory": str(batch_dir),
                        "status": "SKIPPED_ALREADY_INGESTED",
                    }

                raise FileExistsError(
                    "This source file has already been ingested. "
                    "Use a new output root to create a separate batch."
                )

        raise FileExistsError(
            f"Batch directory exists but has no valid successful manifest: {batch_dir}"
        )

    ingestion_time = datetime.now(timezone.utc).isoformat()
    temp_dir = root / f".tmp-{uuid.uuid4().hex}"
    temp_dir.mkdir()

    total_records = 0
    part_count = 0
    original_columns = []

    try:
        for part_count, chunk in enumerate(
            pd.read_csv(source, chunksize=chunksize), start=1
        ):
            if part_count == 1:
                original_columns = chunk.columns.tolist()

            start_row = total_records + 1
            end_row = total_records + len(chunk)

            chunk.insert(
                0,
                "source_record_id",
                [
                    f"{source_checksum[:16]}:{row_number:012d}"
                    for row_number in range(start_row, end_row + 1)
                ],
            )

            chunk["source_system"] = source_system
            chunk["source_file"] = source.name
            chunk["ingestion_batch_id"] = batch_id
            chunk["ingested_at_utc"] = ingestion_time

            output_file = temp_dir / f"part-{part_count:05d}.parquet"

            chunk.to_parquet(
                output_file,
                engine="pyarrow",
                compression="snappy",
                index=False,
            )

            total_records += len(chunk)

        if total_records == 0:
            raise ValueError("Source CSV contains no records")

        manifest = {
            "batch_id": batch_id,
            "source_system": source_system,
            "source_file": source.name,
            "source_sha256": source_checksum,
            "source_size_bytes": source.stat().st_size,
            "ingested_at_utc": ingestion_time,
            "total_records": total_records,
            "total_parts": part_count,
            "original_columns": original_columns,
            "output_format": "parquet",
            "compression": "snappy",
            "status": "SUCCESS",
        }

        with (temp_dir / "manifest.json").open("w") as file:
            json.dump(manifest, file, indent=4)

        # Publish the complete batch only after all output is ready.
        temp_dir.rename(batch_dir)

        return {
            **manifest,
            "output_directory": str(batch_dir),
            "status": "SUCCESS",
        }

    except Exception:
        shutil.rmtree(temp_dir, ignore_errors=True)
        raise
