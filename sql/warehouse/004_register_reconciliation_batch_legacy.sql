-- LEGACY / REFERENCE ONLY
-- Do not execute this script.
--
-- Batch registration is now performed dynamically by:
-- src/datalakex/storage/warehouse_loader.py
--
-- The loader registers batches from their Gold manifests and validates
-- immutable metadata inside the warehouse loading transaction.
--
-- This file is retained only as a historical reference for the initial
-- PaySim batch registration.

-- DataLakeX: Register a successful Gold reconciliation batch

BEGIN;

INSERT INTO warehouse.dim_batch (
    source_batch_id,
    reconciliation_run_id,
    source_sha256,
    reconciliation_rule_version,
    source_record_count,
    reconciled_record_count,
    reconciled_at_utc
)
VALUES (
    '16910f90577b0d981bf8ff289714510b',
    '38b0403b-6e12-4826-8109-53704ed55825',
    '16910f90577b0d981bf8ff289714510bb89bc71bff7d3f220f024e287e4eea6b',
    '1.0.0',
    2684404,
    2684404,
    '2026-11-30T06:57:25.372261+00:00'
)
ON CONFLICT (source_batch_id, reconciliation_run_id)
DO UPDATE SET
    source_sha256 = EXCLUDED.source_sha256,
    reconciliation_rule_version = EXCLUDED.reconciliation_rule_version,
    source_record_count = EXCLUDED.source_record_count,
    reconciled_record_count = EXCLUDED.reconciled_record_count,
    reconciled_at_utc = EXCLUDED.reconciled_at_utc;

COMMIT;
