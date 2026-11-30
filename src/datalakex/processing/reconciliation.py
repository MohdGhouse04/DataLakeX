"""Deterministic financial transaction reconciliation utilities."""

from __future__ import annotations

import hashlib
from decimal import Decimal, InvalidOperation

import pandas as pd


RECONCILIATION_STATUSES = {
    "MATCHED",
    "MISSING_BANK",
    "MISSING_GATEWAY",
    "AMOUNT_MISMATCH",
    "DELAYED_SETTLEMENT",
    "DUPLICATE_EXTERNAL_RECORD",
}


def generate_external_reference(
    source_record_id: str,
    system_name: str,
) -> str:
    """Generate a stable external transaction reference."""

    if not source_record_id or not source_record_id.strip():
        raise ValueError("source_record_id cannot be empty")

    if not system_name or not system_name.strip():
        raise ValueError("system_name cannot be empty")

    system = system_name.strip().upper()
    raw = f"{system.lower()}:{source_record_id.strip()}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    return f"{system}-{digest}"


def classify_reconciliation(
    source_amount: float,
    external_amount: float | None,
    external_exists: bool,
    external_system: str = "BANK",
    settlement_delay: int = 0,
    max_settlement_delay: int = 2,
) -> str:
    """Classify a source transaction against an external system record."""

    system = external_system.strip().upper()

    if system not in {"BANK", "GATEWAY"}:
        raise ValueError("external_system must be BANK or GATEWAY")

    if settlement_delay < 0 or max_settlement_delay < 0:
        raise ValueError("Settlement delays cannot be negative")

    if not external_exists:
        return f"MISSING_{system}"

    if external_amount is None or pd.isna(external_amount):
        return "AMOUNT_MISMATCH"

    try:
        source_value = Decimal(str(source_amount))
        external_value = Decimal(str(external_amount))
    except (InvalidOperation, ValueError):
        return "AMOUNT_MISMATCH"

    if not source_value.is_finite() or not external_value.is_finite():
        return "AMOUNT_MISMATCH"

    if source_value.quantize(Decimal("0.01")) != external_value.quantize(
        Decimal("0.01")
    ):
        return "AMOUNT_MISMATCH"

    if settlement_delay > max_settlement_delay:
        return "DELAYED_SETTLEMENT"

    return "MATCHED"
