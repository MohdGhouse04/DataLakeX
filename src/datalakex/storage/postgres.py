"""PostgreSQL connection management for DataLakeX."""

import os
from pathlib import Path

import psycopg
from dotenv import dotenv_values
from psycopg import Connection


PROJECT_ROOT = Path(__file__).resolve().parents[3]
ENV_FILE = PROJECT_ROOT / ".env"


def create_connection() -> Connection:
    """Create a PostgreSQL connection using local environment configuration."""

    env_values = dotenv_values(ENV_FILE)

    password = (
        os.getenv("POSTGRES_APP_PASSWORD")
        or env_values.get("POSTGRES_APP_PASSWORD")
        or os.getenv("POSTGRES_PASSWORD")
        or env_values.get("POSTGRES_PASSWORD")
    )

    if not password:
        raise RuntimeError(
            f"POSTGRES_APP_PASSWORD is missing from environment or {ENV_FILE}"
        )

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5433"))
    database = os.getenv("POSTGRES_DB", "datalakex_warehouse")
    username = os.getenv("POSTGRES_USER", "datalakex_app")

    return psycopg.connect(
        host=host,
        port=port,
        dbname=database,
        user=username,
        password=password,
        connect_timeout=10,
        application_name="datalakex",
    )
