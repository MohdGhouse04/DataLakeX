\set ON_ERROR_STOP on

\getenv airflow_db_password AIRFLOW_DB_PASSWORD
\getenv datalakex_app_password POSTGRES_APP_PASSWORD

-- Create the dedicated Airflow metadata database role.
SELECT format(
    'CREATE ROLE airflow LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE',
    :'airflow_db_password'
)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = 'airflow'
)
\gexec

-- Keep the Airflow role restricted and synchronize its password.
SELECT format(
    'ALTER ROLE airflow WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE',
    :'airflow_db_password'
)
\gexec

-- Create the Airflow metadata database if it does not exist.
SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_database WHERE datname = 'airflow'
)
\gexec

-- Create the restricted DataLakeX application role.
SELECT format(
    'CREATE ROLE datalakex_app LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE',
    :'datalakex_app_password'
)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = 'datalakex_app'
)
\gexec

-- Keep the application role restricted and synchronize its password.
SELECT format(
    'ALTER ROLE datalakex_app WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE',
    :'datalakex_app_password'
)
\gexec
