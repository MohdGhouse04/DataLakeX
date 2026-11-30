-- DataLakeX: PostgreSQL analytical warehouse
-- Schema and dimensional tables

BEGIN;

CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS warehouse.dim_reconciliation_status (
    status_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status_code VARCHAR(40) NOT NULL UNIQUE,
    status_description TEXT NOT NULL,
    is_exception BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_transaction_type (
    transaction_type_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_type_code VARCHAR(30) NOT NULL UNIQUE,
    transaction_type_description TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_source_system (
    source_system_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_system_code VARCHAR(50) NOT NULL UNIQUE,
    source_system_description TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_batch (
    batch_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_batch_id VARCHAR(64) NOT NULL,
    reconciliation_run_id UUID NOT NULL,
    source_sha256 CHAR(64) NOT NULL,
    reconciliation_rule_version VARCHAR(20) NOT NULL,
    source_record_count BIGINT NOT NULL CHECK (source_record_count >= 0),
    reconciled_record_count BIGINT NOT NULL CHECK (reconciled_record_count >= 0),
    reconciled_at_utc TIMESTAMPTZ NOT NULL,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_batch_run UNIQUE (source_batch_id, reconciliation_run_id),
    CONSTRAINT chk_batch_sha256
        CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT chk_batch_reconciled_count
        CHECK (reconciled_record_count <= source_record_count)
);

COMMIT;
