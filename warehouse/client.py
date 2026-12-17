"""Stage 02: Warehouse inspection and query helpers."""

from __future__ import annotations

from pathlib import Path
import duckdb

from config.settings import DUCKDB_PATH, WAREHOUSE_TARGET
from warehouse.cloud_adapter import get_warehouse_connection, get_warehouse_metadata


def get_connection(db_path: Path = DUCKDB_PATH, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    return get_warehouse_connection(db_path=db_path, read_only=read_only)


def get_warehouse_inventory(db_path: Path = DUCKDB_PATH) -> dict:
    """Return schemas, tables, and row counts across raw, staging, intermediate, and mart."""
    meta = get_warehouse_metadata()
    if WAREHOUSE_TARGET == "duckdb" and not db_path.exists():
        return {"connected": False, "metadata": meta, "schemas": {}}

    con = get_connection(db_path, read_only=True)
    try:
        tables = con.execute(
            """
            SELECT table_schema, table_name, table_type
            FROM information_schema.tables
            WHERE table_schema IN ('raw', 'staging', 'intermediate', 'mart')
            ORDER BY
                CASE table_schema
                    WHEN 'raw' THEN 1
                    WHEN 'staging' THEN 2
                    WHEN 'intermediate' THEN 3
                    WHEN 'mart' THEN 4
                    ELSE 5
                END,
                table_name;
            """
        ).fetchall()

        schemas: dict[str, list[dict]] = {}
        total_rows = 0
        for schema, name, ttype in tables:
            cnt = con.execute(f'SELECT COUNT(*) FROM "{schema}"."{name}";').fetchone()[0]
            total_rows += cnt
            schemas.setdefault(schema, []).append({
                "table": name,
                "type": ttype,
                "row_count": cnt,
            })

        return {
            "connected": True,
            "metadata": meta,
            "total_rows": total_rows,
            "schemas": schemas,
        }
    finally:
        con.close()
