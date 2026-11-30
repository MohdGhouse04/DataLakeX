-- DataLakeX: Central transaction-level fact table

BEGIN;

CREATE TABLE IF NOT EXISTS warehouse.fact_reconciliation (
    reconciliation_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_record_id VARCHAR(128) NOT NULL,

    batch_key BIGINT NOT NULL,
    status_key SMALLINT NOT NULL,
    transaction_type_key SMALLINT NOT NULL,
    source_system_key SMALLINT NOT NULL,

    source_amount NUMERIC(20, 2) NOT NULL,
    bank_amount NUMERIC(20, 2),
    gateway_amount NUMERIC(20, 2),
    settlement_amount NUMERIC(20, 2),

    source_step BIGINT NOT NULL,
    settlement_step BIGINT NOT NULL,
    settlement_delay BIGINT NOT NULL,

    bank_transaction_id VARCHAR(128),
    bank_status VARCHAR(40),

    gateway_transaction_id VARCHAR(128),
    gateway_status VARCHAR(40),

    settlement_id VARCHAR(128),
    settlement_status VARCHAR(40),

    source_file TEXT NOT NULL,
    ingestion_batch_id VARCHAR(64) NOT NULL,

    reconciled_at_utc TIMESTAMPTZ NOT NULL,
    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_fact_batch
        FOREIGN KEY (batch_key)
        REFERENCES warehouse.dim_batch(batch_key)
        ON DELETE RESTRICT,

    CONSTRAINT fk_fact_status
        FOREIGN KEY (status_key)
        REFERENCES warehouse.dim_reconciliation_status(status_key)
        ON DELETE RESTRICT,

    CONSTRAINT fk_fact_transaction_type
        FOREIGN KEY (transaction_type_key)
        REFERENCES warehouse.dim_transaction_type(transaction_type_key)
        ON DELETE RESTRICT,

    CONSTRAINT fk_fact_source_system
        FOREIGN KEY (source_system_key)
        REFERENCES warehouse.dim_source_system(source_system_key)
        ON DELETE RESTRICT,

    CONSTRAINT uq_fact_source_batch
        UNIQUE (source_record_id, batch_key),

    CONSTRAINT chk_fact_source_amount
        CHECK (source_amount >= 0),

    CONSTRAINT chk_fact_external_amounts
        CHECK (
            (bank_amount IS NULL OR bank_amount >= 0)
            AND (gateway_amount IS NULL OR gateway_amount >= 0)
            AND (settlement_amount IS NULL OR settlement_amount >= 0)
        ),

    CONSTRAINT chk_fact_steps
        CHECK (
            source_step > 0
            AND settlement_step >= source_step
            AND settlement_delay >= 0
        )
);

CREATE INDEX IF NOT EXISTS idx_fact_status
    ON warehouse.fact_reconciliation(status_key);

CREATE INDEX IF NOT EXISTS idx_fact_transaction_type
    ON warehouse.fact_reconciliation(transaction_type_key);

CREATE INDEX IF NOT EXISTS idx_fact_batch
    ON warehouse.fact_reconciliation(batch_key);

CREATE INDEX IF NOT EXISTS idx_fact_reconciled_at
    ON warehouse.fact_reconciliation(reconciled_at_utc);

COMMIT;
