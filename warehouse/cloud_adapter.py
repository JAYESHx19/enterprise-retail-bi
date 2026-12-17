"""Stage 02: Multi-Cloud Warehouse Connection & Target Adapter (DuckDB, MotherDuck, Snowflake, BigQuery, Databricks)."""

from __future__ import annotations

import os
from pathlib import Path
import duckdb

from config.settings import (
    DUCKDB_PATH,
    MOTHERDUCK_DB,
    MOTHERDUCK_TOKEN,
    WAREHOUSE_TARGET,
)


def get_warehouse_metadata() -> dict:
    """Return active warehouse engine, cloud status, and configured cloud targets."""
    target = WAREHOUSE_TARGET
    motherduck_ready = bool(MOTHERDUCK_TOKEN)
    snowflake_ready = bool(os.getenv("SNOWFLAKE_ACCOUNT") and os.getenv("SNOWFLAKE_USER"))
    bigquery_ready = bool(os.getenv("GCP_PROJECT_ID"))
    databricks_ready = bool(os.getenv("DATABRICKS_HOST") and os.getenv("DATABRICKS_TOKEN"))

    is_cloud = target in ("motherduck", "snowflake", "bigquery", "databricks")
    return {
        "active_target": target,
        "is_cloud": is_cloud,
        "targets": {
            "duckdb": {"configured": True, "mode": "Local Lakehouse"},
            "motherduck": {"configured": motherduck_ready, "mode": "Serverless Cloud DuckDB"},
            "snowflake": {"configured": snowflake_ready, "mode": "Cloud Data Warehouse"},
            "bigquery": {"configured": bigquery_ready, "mode": "Cloud Data Warehouse"},
            "databricks": {"configured": databricks_ready, "mode": "Cloud Lakehouse"},
        },
    }


def get_warehouse_connection(
    db_path: Path = DUCKDB_PATH,
    read_only: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Open connection to MotherDuck cloud if configured, otherwise local DuckDB."""
    if WAREHOUSE_TARGET == "motherduck" and MOTHERDUCK_TOKEN:
        con = duckdb.connect(f"md:?motherduck_token={MOTHERDUCK_TOKEN}")
        con.execute(f"CREATE DATABASE IF NOT EXISTS {MOTHERDUCK_DB};")
        con.execute(f"USE {MOTHERDUCK_DB};")
        return con

    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path), read_only=read_only)
