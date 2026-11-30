import pytest

from datalakex.processing.reconciliation import (
    classify_reconciliation,
    generate_external_reference,
)


def test_external_reference_is_deterministic():
    first = generate_external_reference("record-001", "bank")
    second = generate_external_reference("record-001", "bank")

    assert first == second
    assert first.startswith("BANK-")


def test_external_reference_differs_by_system():
    bank = generate_external_reference("record-001", "bank")
    gateway = generate_external_reference("record-001", "gateway")

    assert bank != gateway


@pytest.mark.parametrize(
    ("source", "external", "system", "expected"),
    [
        (100.00, 100.00, "BANK", "MATCHED"),
        (100.00, 100.00, "GATEWAY", "MATCHED"),
        (100.00, 101.00, "BANK", "AMOUNT_MISMATCH"),
        (100.00, None, "BANK", "AMOUNT_MISMATCH"),
        (100.00, 100.00, "BANK", "DELAYED_SETTLEMENT"),
    ],
)
def test_reconciliation_classification(source, external, system, expected):
    delay = 5 if expected == "DELAYED_SETTLEMENT" else 0

    result = classify_reconciliation(
        source_amount=source,
        external_amount=external,
        external_exists=True,
        external_system=system,
        settlement_delay=delay,
        max_settlement_delay=2,
    )

    assert result == expected


def test_missing_bank_record():
    result = classify_reconciliation(
        100.00, None, False, external_system="BANK"
    )

    assert result == "MISSING_BANK"


def test_missing_gateway_record():
    result = classify_reconciliation(
        100.00, None, False, external_system="GATEWAY"
    )

    assert result == "MISSING_GATEWAY"


def test_currency_precision_comparison():
    result = classify_reconciliation(
        100.001, 100.00, True, external_system="BANK"
    )

    assert result == "MATCHED"


def test_negative_settlement_delay_is_rejected():
    with pytest.raises(ValueError, match="cannot be negative"):
        classify_reconciliation(
            100.00,
            100.00,
            True,
            settlement_delay=-1,
        )


def test_invalid_external_system_is_rejected():
    with pytest.raises(ValueError, match="external_system"):
        classify_reconciliation(
            100.00,
            100.00,
            True,
            external_system="UNKNOWN",
        )
