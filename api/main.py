"""Stage 04: Real-Time FastAPI Analytics, SSE Streaming, and AI-Ready Data Activation Server."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
from typing import Optional

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from config.settings import (
    BASE_DIR,
    DUCKDB_PATH,
    STREAM_ENABLED,
    STREAM_POLL_SECONDS,
    WAREHOUSE_TARGET,
)
from pipeline.orchestrator import run_full_pipeline
from pipeline.transform_runner import run_transformations
from warehouse.client import get_connection, get_warehouse_inventory
from warehouse.cloud_adapter import get_warehouse_metadata

DASHBOARD_DIR = BASE_DIR / "dashboard"

_stream_subscribers: set[asyncio.Queue] = set()


async def _broadcast_event(event_type: str, payload: dict) -> None:
    message = f"event: {event_type}\ndata: {json.dumps(payload)}\n\n"
    for queue in list(_stream_subscribers):
        await queue.put(message)


async def _realtime_stream_loop() -> None:
    """Continuously poll live external APIs and push real-time updates to SSE clients."""
    while True:
        await asyncio.sleep(STREAM_POLL_SECONDS)
        try:
            result = await asyncio.to_thread(run_full_pipeline, DUCKDB_PATH, "live")
            await _broadcast_event(
                "pipeline_update",
                {
                    "batch_id": result["stage_01_elt"]["batch_id"],
                    "ingested_at": result["stage_01_elt"]["ingested_at"],
                    "total_rows": result["stage_01_elt"]["total_rows"],
                    "duration_ms": result["stage_01_elt"]["duration_ms"],
                    "mode": result["stage_01_elt"]["mode"],
                },
            )
        except Exception as exc:
            await _broadcast_event("stream_error", {"error": str(exc)})


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task: Optional[asyncio.Task] = None
    if STREAM_ENABLED:
        task = asyncio.create_task(_realtime_stream_loop())
    try:
        yield
    finally:
        if task:
            task.cancel()


app = FastAPI(
    title="Enterprise Retail BI Architecture — Real-Time API",
    description="Real-time ELT, Cloud Data Warehouse, dbt, and BI/AI activation layer.",
    version="2.0.0",
    lifespan=lifespan,
)

if DASHBOARD_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR)), name="static")


class PipelineRunRequest(BaseModel):
    mode: str = "live"
    pos_count: int = 250
    ecom_count: int = 180
    seed: int = 42


class WebhookTransaction(BaseModel):
    channel: str = "POS"
    store_id: str = "UK-LDN-01"
    region: str = "United Kingdom"
    sku: str
    customer_id: str
    quantity: int
    unit_price: float
    discount_amount: float = 0.0
    payment_method: str = "Card"


def _ensure_warehouse_ready() -> None:
    if WAREHOUSE_TARGET == "duckdb" and not DUCKDB_PATH.exists():
        run_full_pipeline(db_path=DUCKDB_PATH, mode="live")


@app.get("/")
def serve_dashboard() -> FileResponse:
    return FileResponse(str(DASHBOARD_DIR / "index.html"))


@app.get("/api/health")
def health() -> dict:
    return {
        "status": "ok",
        "warehouse": get_warehouse_metadata(),
        "stream_enabled": STREAM_ENABLED,
        "stream_poll_seconds": STREAM_POLL_SECONDS,
    }


@app.post("/api/pipeline/run")
async def trigger_pipeline(payload: Optional[PipelineRunRequest] = None) -> dict:
    req = payload or PipelineRunRequest()
    result = await asyncio.to_thread(
        run_full_pipeline,
        DUCKDB_PATH,
        req.mode,
        req.pos_count,
        req.ecom_count,
        req.seed,
    )
    await _broadcast_event(
        "pipeline_update",
        {
            "batch_id": result["stage_01_elt"]["batch_id"],
            "ingested_at": result["stage_01_elt"]["ingested_at"],
            "total_rows": result["stage_01_elt"]["total_rows"],
            "duration_ms": result["stage_01_elt"]["duration_ms"],
            "mode": result["stage_01_elt"]["mode"],
        },
    )
    return result


@app.post("/api/ingest/webhook")
async def ingest_webhook_event(tx: WebhookTransaction) -> dict:
    """Ingest a real-time POS or eCommerce transaction event via webhook and refresh marts."""
    from datetime import datetime, timezone
    import uuid

    _ensure_warehouse_ready()
    now_iso = datetime.now(timezone.utc).isoformat()
    sale_id = f"{'POS' if tx.channel == 'POS' else 'WEB'}-WH-{uuid.uuid4().hex[:8].upper()}"
    net_amount = round(max(0.0, tx.quantity * tx.unit_price - tx.discount_amount), 2)

    con = get_connection(DUCKDB_PATH)
    try:
        if tx.channel == "POS":
            con.execute(
                """
                INSERT INTO raw.pos_transactions (
                    transaction_id, store_id, store_name, region, register_id, sku,
                    customer_id, quantity, unit_price, discount_amount, net_amount,
                    payment_method, transaction_ts, _source_system, _batch_id, _ingested_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    sale_id, tx.store_id, "Live Webhook Store", tx.region, "REG-WH",
                    tx.sku, tx.customer_id, tx.quantity, tx.unit_price, tx.discount_amount,
                    net_amount, tx.payment_method, now_iso, "webhook", "live-webhook", now_iso,
                ],
            )
        else:
            con.execute(
                """
                INSERT INTO raw.ecommerce_orders (
                    order_id, session_id, sku, customer_id, quantity, unit_price,
                    discount_amount, shipping_fee, net_amount, acquisition_channel,
                    fulfillment_status, region, order_ts, _source_system, _batch_id, _ingested_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    sale_id, "SESS-WEBHOOK", tx.sku, tx.customer_id, tx.quantity, tx.unit_price,
                    tx.discount_amount, 0.0, net_amount, "Live Webhook", "Processing",
                    tx.region, now_iso, "webhook", "live-webhook", now_iso,
                ],
            )
    finally:
        con.close()

    transform_summary = await asyncio.to_thread(run_transformations, DUCKDB_PATH)
    await _broadcast_event("pipeline_update", {"batch_id": "live-webhook", "sale_id": sale_id})
    return {"status": "INGESTED", "sale_id": sale_id, "models_built": transform_summary["models_built"]}


@app.get("/api/stream/events")
async def stream_events() -> StreamingResponse:
    """Server-Sent Events (SSE) stream pushing real-time pipeline & KPI updates."""
    queue: asyncio.Queue = asyncio.Queue()
    _stream_subscribers.add(queue)

    async def event_generator():
        try:
            yield f"event: connected\ndata: {json.dumps({'stream_poll_seconds': STREAM_POLL_SECONDS})}\n\n"
            while True:
                msg = await queue.get()
                yield msg
        except asyncio.CancelledError:
            pass
        finally:
            _stream_subscribers.discard(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/api/architecture/status")
def architecture_status() -> dict:
    _ensure_warehouse_ready()
    inventory = get_warehouse_inventory(DUCKDB_PATH)
    con = get_connection(DUCKDB_PATH, read_only=True)
    try:
        latest_run = con.execute(
            """
            SELECT batch_id, CAST(ingested_at AS VARCHAR), mode, total_rows, duration_ms, status
            FROM raw.elt_pipeline_runs
            ORDER BY ingested_at DESC
            LIMIT 1;
            """
        ).fetchone()

        test_rows = con.execute(
            """
            SELECT test_name, status, failing_rows, CAST(tested_at AS VARCHAR)
            FROM mart.dbt_test_results
            ORDER BY test_name;
            """
        ).fetchall()

        api_telemetry = con.execute(
            "SELECT source, url, latency_ms, records FROM raw.api_fetch_telemetry;"
        ).fetchall()

        fx_rows = con.execute(
            "SELECT target_currency, rate FROM raw.fx_rates ORDER BY target_currency;"
        ).fetchall()
    finally:
        con.close()

    return {
        "stage_01_ingestion": {
            "sources": ["POS", "ERP", "eCommerce", "Other Sources"],
            "latest_batch": {
                "batch_id": latest_run[0],
                "ingested_at": latest_run[1],
                "mode": latest_run[2],
                "total_rows": latest_run[3],
                "duration_ms": latest_run[4],
                "status": latest_run[5],
            }
            if latest_run
            else None,
            "api_telemetry": [
                {"source": r[0], "url": r[1], "latency_ms": r[2], "records": r[3]}
                for r in api_telemetry
            ],
        },
        "stage_02_warehouse": inventory,
        "stage_03_transformation": {
            "tool": "dbt",
            "tests_passed": sum(1 for r in test_rows if r[1] == "PASS"),
            "tests_total": len(test_rows),
            "tests": [
                {"test_name": r[0], "status": r[1], "failing_rows": r[2], "tested_at": r[3]}
                for r in test_rows
            ],
        },
        "stage_04_activation": {
            "targets": ["Power BI", "Looker", "AQe Interfaces"],
            "ai_ready_endpoint": "/api/ai-ready/features",
            "sse_stream_endpoint": "/api/stream/events",
            "fx_rates": [{"currency": r[0], "rate": r[1]} for r in fx_rows],
        },
        "stage_05_outcomes": [
            "Real-time Visibility",
            "Faster Decisions",
            "Higher Margins",
        ],
    }


@app.get("/api/outcomes/executive")
def executive_outcomes(
    channel: Optional[str] = Query(default=None, description="Optional filter: POS or eCommerce"),
    region: Optional[str] = Query(default=None, description="Optional region filter"),
) -> dict:
    _ensure_warehouse_ready()
    con = get_connection(DUCKDB_PATH, read_only=True)
    try:
        clauses = ["1=1"]
        params: list[str] = []
        if channel and channel != "ALL":
            clauses.append("channel = ?")
            params.append(channel)
        if region and region != "ALL":
            clauses.append("region = ?")
            params.append(region)
        where_sql = " AND ".join(clauses)

        kpis = con.execute(
            f"""
            SELECT
                COUNT(DISTINCT sale_id) AS total_orders,
                COALESCE(SUM(quantity), 0) AS total_units,
                COALESCE(ROUND(SUM(net_amount), 2), 0.0) AS net_revenue,
                COALESCE(ROUND(SUM(discount_amount), 2), 0.0) AS total_discounts,
                COALESCE(ROUND(SUM(gross_margin_amount), 2), 0.0) AS gross_margin,
                COALESCE(ROUND((SUM(gross_margin_amount) / NULLIF(SUM(net_amount), 0)) * 100, 2), 0.0) AS gross_margin_pct
            FROM mart.fct_retail_sales
            WHERE {where_sql};
            """,
            params,
        ).fetchone()

        daily_trend = con.execute(
            f"""
            SELECT
                CAST(sale_date AS VARCHAR) AS sale_date,
                ROUND(SUM(CASE WHEN channel = 'POS' THEN net_amount ELSE 0 END), 2) AS pos_revenue,
                ROUND(SUM(CASE WHEN channel = 'eCommerce' THEN net_amount ELSE 0 END), 2) AS ecom_revenue,
                ROUND(SUM(gross_margin_amount), 2) AS gross_margin
            FROM mart.fct_retail_sales
            WHERE {where_sql}
            GROUP BY 1
            ORDER BY 1;
            """,
            params,
        ).fetchall()

        by_category = con.execute(
            f"""
            SELECT
                category,
                COUNT(DISTINCT sale_id) AS orders,
                ROUND(SUM(net_amount), 2) AS net_revenue,
                ROUND(SUM(gross_margin_amount), 2) AS gross_margin,
                ROUND((SUM(gross_margin_amount) / NULLIF(SUM(net_amount), 0)) * 100, 2) AS margin_pct
            FROM mart.fct_retail_sales
            WHERE {where_sql}
            GROUP BY 1
            ORDER BY net_revenue DESC
            LIMIT 8;
            """,
            params,
        ).fetchall()

        by_region = con.execute(
            f"""
            SELECT
                region,
                ROUND(SUM(net_amount), 2) AS net_revenue,
                ROUND(SUM(gross_margin_amount), 2) AS gross_margin,
                COUNT(DISTINCT sale_id) AS orders
            FROM mart.fct_retail_sales
            WHERE {where_sql}
            GROUP BY 1
            ORDER BY net_revenue DESC;
            """,
            params,
        ).fetchall()

        stock_alerts = con.execute(
            """
            SELECT
                sku,
                product_name,
                category,
                store_id,
                stock_on_hand,
                reorder_point,
                lead_time_days,
                stock_status
            FROM mart.mart_inventory_health
            WHERE stock_status IN ('CRITICAL', 'REORDER')
            ORDER BY stock_on_hand ASC
            LIMIT 10;
            """
        ).fetchall()

        top_products = con.execute(
            f"""
            SELECT
                sku,
                product_name,
                category,
                SUM(quantity) AS units_sold,
                ROUND(SUM(net_amount), 2) AS net_revenue,
                ROUND((SUM(gross_margin_amount) / NULLIF(SUM(net_amount), 0)) * 100, 2) AS margin_pct
            FROM mart.fct_retail_sales
            WHERE {where_sql}
            GROUP BY 1, 2, 3
            ORDER BY net_revenue DESC
            LIMIT 6;
            """,
            params,
        ).fetchall()
    finally:
        con.close()

    return {
        "kpis": {
            "total_orders": kpis[0],
            "total_units": kpis[1],
            "net_revenue": kpis[2],
            "total_discounts": kpis[3],
            "gross_margin": kpis[4],
            "gross_margin_pct": kpis[5],
            "aov": round(kpis[2] / kpis[0], 2) if kpis[0] else 0.0,
        },
        "daily_trend": [
            {"date": r[0], "pos_revenue": r[1], "ecom_revenue": r[2], "gross_margin": r[3]}
            for r in daily_trend
        ],
        "by_category": [
            {"category": r[0], "orders": r[1], "net_revenue": r[2], "gross_margin": r[3], "margin_pct": r[4]}
            for r in by_category
        ],
        "by_region": [
            {"region": r[0], "net_revenue": r[1], "gross_margin": r[2], "orders": r[3]}
            for r in by_region
        ],
        "stock_alerts": [
            {
                "sku": r[0],
                "product_name": r[1],
                "category": r[2],
                "store_id": r[3],
                "stock_on_hand": r[4],
                "reorder_point": r[5],
                "lead_time_days": r[6],
                "stock_status": r[7],
            }
            for r in stock_alerts
        ],
        "top_products": [
            {
                "sku": r[0],
                "product_name": r[1],
                "category": r[2],
                "units_sold": r[3],
                "net_revenue": r[4],
                "margin_pct": r[5],
            }
            for r in top_products
        ],
    }


@app.get("/api/ai-ready/features")
def ai_ready_features() -> dict:
    """Serve clean, normalized, AI-ready customer & SKU feature vectors from mart tables."""
    _ensure_warehouse_ready()
    con = get_connection(DUCKDB_PATH, read_only=True)
    try:
        rows = con.execute(
            """
            SELECT
                customer_id,
                loyalty_tier,
                preferred_channel,
                total_orders,
                lifetime_spend,
                lifetime_margin,
                return_rate_pct
            FROM mart.dim_customers
            ORDER BY lifetime_spend DESC
            LIMIT 25;
            """
        ).fetchall()
    finally:
        con.close()

    return {
        "schema": "mart.dim_customers",
        "purpose": "AI-ready customer LTV & churn/upsell scoring features",
        "count": len(rows),
        "records": [
            {
                "customer_id": r[0],
                "loyalty_tier": r[1],
                "preferred_channel": r[2],
                "total_orders": r[3],
                "lifetime_spend": r[4],
                "lifetime_margin": r[5],
                "return_rate_pct": r[6],
            }
            for r in rows
        ],
    }
