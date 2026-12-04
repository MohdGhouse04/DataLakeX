\set ON_ERROR_STOP on

-- Allow the application role to connect to the warehouse database.
GRANT CONNECT, TEMPORARY
ON DATABASE datalakex_warehouse
TO datalakex_app;

-- Allow access to the warehouse schema without allowing DDL changes.
GRANT USAGE
ON SCHEMA warehouse
TO datalakex_app;

REVOKE CREATE
ON SCHEMA warehouse
FROM datalakex_app;

-- Read access to existing warehouse tables and analytical views.
GRANT SELECT
ON ALL TABLES IN SCHEMA warehouse
TO datalakex_app;

-- The application loader may insert batches and reconciliation facts.
GRANT INSERT
ON warehouse.dim_batch, warehouse.fact_reconciliation
TO datalakex_app;

-- Allow access to existing sequences used by warehouse tables.
GRANT USAGE, SELECT
ON ALL SEQUENCES IN SCHEMA warehouse
TO datalakex_app;

-- Automatically grant read access to future tables and views
-- created by the warehouse owner.
ALTER DEFAULT PRIVILEGES
FOR ROLE datalakex
IN SCHEMA warehouse
GRANT SELECT ON TABLES TO datalakex_app;

-- Automatically grant sequence access for future warehouse objects.
ALTER DEFAULT PRIVILEGES
FOR ROLE datalakex
IN SCHEMA warehouse
GRANT USAGE, SELECT ON SEQUENCES TO datalakex_app;
