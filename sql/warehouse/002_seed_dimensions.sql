-- DataLakeX: Seed warehouse dimension tables

BEGIN;

INSERT INTO warehouse.dim_reconciliation_status
    (status_code, status_description, is_exception)
VALUES
    ('MATCHED', 'Transaction matched successfully across external feeds.', FALSE),
    ('MISSING_BANK', 'Transaction has no corresponding bank record.', TRUE),
    ('MISSING_GATEWAY', 'Transaction has no corresponding payment gateway record.', TRUE),
    ('AMOUNT_MISMATCH', 'Transaction amounts differ across source and external feeds.', TRUE),
    ('DELAYED_SETTLEMENT', 'Settlement occurred beyond the configured delay threshold.', TRUE)
ON CONFLICT (status_code)
DO UPDATE SET
    status_description = EXCLUDED.status_description,
    is_exception = EXCLUDED.is_exception;

INSERT INTO warehouse.dim_transaction_type
    (transaction_type_code, transaction_type_description)
VALUES
    ('PAYMENT', 'Customer payment transaction.'),
    ('TRANSFER', 'Financial transfer transaction.')
ON CONFLICT (transaction_type_code)
DO UPDATE SET
    transaction_type_description = EXCLUDED.transaction_type_description;

INSERT INTO warehouse.dim_source_system
    (source_system_code, source_system_description)
VALUES
    ('PAYSIM', 'Synthetic mobile money transaction dataset used as the originating source.')
ON CONFLICT (source_system_code)
DO UPDATE SET
    source_system_description = EXCLUDED.source_system_description;

COMMIT;
