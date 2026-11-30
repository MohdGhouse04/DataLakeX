-- DataLakeX: PostgreSQL analytical views

BEGIN;

CREATE OR REPLACE VIEW warehouse.vw_reconciliation_status_summary AS
SELECT
    b.source_batch_id,
    s.status_code AS reconciliation_status,
    s.is_exception,
    COUNT(*) AS record_count,
    ROUND(
        COUNT(*) * 100.0
        / NULLIF(SUM(COUNT(*)) OVER (PARTITION BY f.batch_key), 0),
        2
    ) AS percentage,
    SUM(f.source_amount) AS source_amount_total
FROM warehouse.fact_reconciliation f
JOIN warehouse.dim_batch b
    ON f.batch_key = b.batch_key
JOIN warehouse.dim_reconciliation_status s
    ON f.status_key = s.status_key
GROUP BY
    f.batch_key,
    b.source_batch_id,
    s.status_code,
    s.is_exception;


CREATE OR REPLACE VIEW warehouse.vw_transaction_type_summary AS
SELECT
    b.source_batch_id,
    t.transaction_type_code,
    COUNT(*) AS record_count,
    SUM(f.source_amount) AS source_amount_total,
    ROUND(AVG(f.source_amount), 2) AS average_source_amount
FROM warehouse.fact_reconciliation f
JOIN warehouse.dim_batch b
    ON f.batch_key = b.batch_key
JOIN warehouse.dim_transaction_type t
    ON f.transaction_type_key = t.transaction_type_key
GROUP BY
    f.batch_key,
    b.source_batch_id,
    t.transaction_type_code;


CREATE OR REPLACE VIEW warehouse.vw_settlement_delay_summary AS
SELECT
    b.source_batch_id,
    CASE
        WHEN f.settlement_delay = 0 THEN '0_STEPS'
        WHEN f.settlement_delay BETWEEN 1 AND 2 THEN '1_TO_2_STEPS'
        WHEN f.settlement_delay BETWEEN 3 AND 5 THEN '3_TO_5_STEPS'
        ELSE '6_PLUS_STEPS'
    END AS settlement_delay_bucket,
    COUNT(*) AS record_count,
    SUM(f.source_amount) AS source_amount_total
FROM warehouse.fact_reconciliation f
JOIN warehouse.dim_batch b
    ON f.batch_key = b.batch_key
GROUP BY
    f.batch_key,
    b.source_batch_id,
    CASE
        WHEN f.settlement_delay = 0 THEN '0_STEPS'
        WHEN f.settlement_delay BETWEEN 1 AND 2 THEN '1_TO_2_STEPS'
        WHEN f.settlement_delay BETWEEN 3 AND 5 THEN '3_TO_5_STEPS'
        ELSE '6_PLUS_STEPS'
    END;

COMMIT;
