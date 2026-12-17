"""Stage 03: Transformation Runner executing dbt_retail SQL models & data quality tests on DuckDB."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
import time

import duckdb

from config.settings import DBT_DIR, DUCKDB_PATH
from warehouse.cloud_adapter import get_warehouse_connection

MODEL_DAG = [
    ("staging", "stg_pos_transactions", "VIEW"),
    ("staging", "stg_erp_inventory", "VIEW"),
    ("staging", "stg_ecommerce_orders", "VIEW"),
    ("staging", "stg_loyalty_crm", "VIEW"),
    ("intermediate", "int_unified_sales", "VIEW"),
    ("mart", "dim_products", "TABLE"),
    ("mart", "dim_customers", "TABLE"),
    ("mart", "fct_retail_sales", "TABLE"),
    ("mart", "mart_executive_kpis", "TABLE"),
    ("mart", "mart_inventory_health", "TABLE"),
]

REF_SCHEMA_MAP = {
    "stg_pos_transactions": "staging.stg_pos_transactions",
    "stg_erp_inventory": "staging.stg_erp_inventory",
    "stg_ecommerce_orders": "staging.stg_ecommerce_orders",
    "stg_loyalty_crm": "staging.stg_loyalty_crm",
    "int_unified_sales": "intermediate.int_unified_sales",
    "dim_products": "mart.dim_products",
    "dim_customers": "mart.dim_customers",
    "fct_retail_sales": "mart.fct_retail_sales",
    "mart_executive_kpis": "mart.mart_executive_kpis",
    "mart_inventory_health": "mart.mart_inventory_health",
}


def _compile_dbt_sql(sql_text: str) -> str:
    """Resolve dbt source() and ref() Jinja macros into qualified DuckDB relations."""
    compiled = re.sub(
        r"\{\{\s*source\(\s*['\"]raw_retail['\"]\s*,\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}",
        r"raw.\1",
        sql_text,
    )

    def _replace_ref(match: re.Match) -> str:
        model_name = match.group(1)
        return REF_SCHEMA_MAP.get(model_name, f"mart.{model_name}")

    compiled = re.sub(
        r"\{\{\s*ref\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}",
        _replace_ref,
        compiled,
    )
    return compiled


def _model_file_path(schema: str, model_name: str) -> Path:
    folder = "marts" if schema == "mart" else schema
    return DBT_DIR / "models" / folder / f"{model_name}.sql"


def _run_data_quality_tests(con: duckdb.DuckDBPyConnection) -> list[dict]:
    """Execute dbt-equivalent schema & singular tests and return pass/fail results."""
    checks = [
        ("unique_dim_products_sku", "SELECT sku, COUNT(*) FROM mart.dim_products GROUP BY 1 HAVING COUNT(*) > 1"),
        ("not_null_dim_products_sku", "SELECT * FROM mart.dim_products WHERE sku IS NULL"),
        ("unique_dim_customers_id", "SELECT customer_id, COUNT(*) FROM mart.dim_customers GROUP BY 1 HAVING COUNT(*) > 1"),
        ("unique_fct_retail_sales_id", "SELECT sale_id, COUNT(*) FROM mart.fct_retail_sales GROUP BY 1 HAVING COUNT(*) > 1"),
        ("not_null_fct_retail_sales_id", "SELECT * FROM mart.fct_retail_sales WHERE sale_id IS NULL"),
        (
            "accepted_values_fct_channel",
            "SELECT * FROM mart.fct_retail_sales WHERE channel NOT IN ('POS', 'eCommerce')",
        ),
        (
            "singular_positive_margin_integrity",
            _compile_dbt_sql((DBT_DIR / "tests" / "assert_positive_margin_integrity.sql").read_text(encoding="utf-8")),
        ),
    ]

    tested_at = datetime.now(timezone.utc).isoformat()
    results: list[dict] = []
    for test_name, query in checks:
        failing_rows = len(con.execute(query).fetchall())
        results.append({
            "test_name": test_name,
            "status": "PASS" if failing_rows == 0 else "FAIL",
            "failing_rows": failing_rows,
            "tested_at": tested_at,
        })

    con.execute(
        """
        CREATE OR REPLACE TABLE mart.dbt_test_results (
            test_name VARCHAR,
            status VARCHAR,
            failing_rows INTEGER,
            tested_at TIMESTAMPTZ
        );
        """
    )
    for r in results:
        con.execute(
            "INSERT INTO mart.dbt_test_results VALUES (?, ?, ?, ?);",
            [r["test_name"], r["status"], r["failing_rows"], r["tested_at"]],
        )
    return results


def run_transformations(db_path: Path = DUCKDB_PATH) -> dict:
    """Materialize staging views, intermediate views, mart tables, and run data quality tests."""
    started = time.perf_counter()
    con = get_warehouse_connection(db_path=db_path)
    try:
        for schema in ("staging", "intermediate", "mart"):
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")

        executed_models: list[dict] = []
        for schema, model_name, mat_type in MODEL_DAG:
            sql_path = _model_file_path(schema, model_name)
            compiled_sql = _compile_dbt_sql(sql_path.read_text(encoding="utf-8"))
            con.execute(f"CREATE OR REPLACE {mat_type} {schema}.{model_name} AS {compiled_sql}")
            cnt = con.execute(f"SELECT COUNT(*) FROM {schema}.{model_name};").fetchone()[0]
            executed_models.append({
                "model": f"{schema}.{model_name}",
                "materialization": mat_type,
                "row_count": cnt,
            })

        test_results = _run_data_quality_tests(con)
        passed = sum(1 for t in test_results if t["status"] == "PASS")
        duration_ms = round((time.perf_counter() - started) * 1000, 2)

        return {
            "status": "SUCCESS" if passed == len(test_results) else "WARN",
            "models_built": len(executed_models),
            "models": executed_models,
            "tests_passed": passed,
            "tests_total": len(test_results),
            "test_results": test_results,
            "duration_ms": duration_ms,
        }
    finally:
        con.close()


if __name__ == "__main__":
    import json
    print(json.dumps(run_transformations(), indent=2))
