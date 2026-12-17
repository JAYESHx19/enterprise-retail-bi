"""Stage 01: Real-Time ELT Runner fetching live external retail & FX APIs into the warehouse."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import time
import uuid

from config.settings import DUCKDB_PATH, RAW_DATA_DIR
from ingestion.live_fetcher import fetch_live_retail_data
from ingestion.sources import (
    generate_ecommerce_orders,
    generate_erp_inventory,
    generate_other_sources,
    generate_pos_transactions,
)
from warehouse.cloud_adapter import get_warehouse_connection, get_warehouse_metadata


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")


def _stamp_metadata(records: list[dict], source_system: str, batch_id: str, ingested_at: str) -> list[dict]:
    return [
        {
            **rec,
            "_source_system": source_system,
            "_batch_id": batch_id,
            "_ingested_at": ingested_at,
        }
        for rec in records
    ]


def run_elt_ingestion(
    db_path: Path = DUCKDB_PATH,
    mode: str = "live",
    pos_count: int = 250,
    ecom_count: int = 180,
    seed: int = 42,
) -> dict:
    """Execute end-to-end ELT extraction (live APIs by default) and raw warehouse loading."""
    started = time.perf_counter()
    batch_id = f"batch-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
    ingested_at = datetime.now(timezone.utc).isoformat()

    telemetry = {"mode": "SYNTHETIC_FALLBACK", "fetched_at": ingested_at, "apis": []}
    if mode == "live":
        live = fetch_live_retail_data()
        pos_rows = live["pos_transactions"]
        erp_rows = live["erp_inventory"]
        ecom_rows = live["ecommerce_orders"]
        crm_rows = live["loyalty_crm"]
        fx_rows = live["fx_rates"]
        telemetry = live["telemetry"]
    else:
        pos_rows = generate_pos_transactions(count=pos_count, seed=seed)
        erp_rows = generate_erp_inventory(seed=seed)
        ecom_rows = generate_ecommerce_orders(count=ecom_count, seed=seed)
        crm_rows = generate_other_sources(seed=seed)
        fx_rows = [{"base_currency": "USD", "target_currency": "USD", "rate": 1.0, "fetched_at": ingested_at}]

    sources_payload = {
        "pos_transactions": _stamp_metadata(pos_rows, "pos", batch_id, ingested_at),
        "erp_inventory": _stamp_metadata(erp_rows, "erp", batch_id, ingested_at),
        "ecommerce_orders": _stamp_metadata(ecom_rows, "ecommerce", batch_id, ingested_at),
        "loyalty_crm": _stamp_metadata(crm_rows, "other_sources", batch_id, ingested_at),
        "fx_rates": _stamp_metadata(fx_rows, "fx_api", batch_id, ingested_at),
    }

    con = get_warehouse_connection(db_path=db_path)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.elt_pipeline_runs (
                batch_id VARCHAR PRIMARY KEY,
                ingested_at TIMESTAMPTZ,
                mode VARCHAR,
                total_rows INTEGER,
                duration_ms DOUBLE,
                status VARCHAR
            );
            """
        )

        counts: dict[str, int] = {}
        for table_name, records in sources_payload.items():
            jsonl_path = RAW_DATA_DIR / f"{table_name}.jsonl"
            _write_jsonl(jsonl_path, records)
            con.execute(
                f"CREATE OR REPLACE TABLE raw.{table_name} AS SELECT * FROM read_json_auto(?);",
                [str(jsonl_path)],
            )
            counts[table_name] = len(records)

        telemetry_path = RAW_DATA_DIR / "api_fetch_telemetry.jsonl"
        _write_jsonl(telemetry_path, telemetry.get("apis", [{"source": "offline", "url": "local", "latency_ms": 0.0, "records": sum(counts.values())}]))
        con.execute(
            "CREATE OR REPLACE TABLE raw.api_fetch_telemetry AS SELECT * FROM read_json_auto(?);",
            [str(telemetry_path)],
        )

        total_rows = sum(counts.values())
        duration_ms = round((time.perf_counter() - started) * 1000, 2)

        con.execute(
            """
            INSERT INTO raw.elt_pipeline_runs (batch_id, ingested_at, mode, total_rows, duration_ms, status)
            VALUES (?, ?, ?, ?, ?, 'SUCCESS');
            """,
            [batch_id, ingested_at, telemetry["mode"], total_rows, duration_ms],
        )
    finally:
        con.close()

    return {
        "batch_id": batch_id,
        "ingested_at": ingested_at,
        "mode": telemetry["mode"],
        "warehouse": get_warehouse_metadata(),
        "tables": counts,
        "total_rows": total_rows,
        "duration_ms": duration_ms,
        "apis": telemetry.get("apis", []),
        "status": "SUCCESS",
    }


if __name__ == "__main__":
    print(json.dumps(run_elt_ingestion(), indent=2))
