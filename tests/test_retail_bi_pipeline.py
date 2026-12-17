"""End-to-end verification tests for the Real-Time Enterprise Retail BI Architecture."""

from __future__ import annotations

from pathlib import Path
from fastapi.testclient import TestClient

from api.main import app
from pipeline.orchestrator import run_full_pipeline


def test_pipeline_offline_fallback(tmp_path: Path) -> None:
    test_db = tmp_path / "test_retail_dw.duckdb"
    summary = run_full_pipeline(db_path=test_db, mode="synthetic", pos_count=60, ecom_count=40, seed=99)

    assert summary["stage_01_elt"]["status"] == "SUCCESS"
    assert summary["stage_02_warehouse"]["connected"] is True
    assert set(summary["stage_02_warehouse"]["schemas"].keys()) == {"raw", "staging", "intermediate", "mart"}
    assert summary["stage_03_transform"]["status"] == "SUCCESS"
    assert summary["stage_03_transform"]["tests_passed"] == summary["stage_03_transform"]["tests_total"]


def test_api_endpoints_and_dashboard() -> None:
    client = TestClient(app)

    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert "warehouse" in health.json()

    arch = client.get("/api/architecture/status")
    assert arch.status_code == 200
    arch_data = arch.json()
    assert arch_data["stage_03_transformation"]["tests_passed"] == 7
    assert len(arch_data["stage_01_ingestion"]["api_telemetry"]) >= 1
    assert arch_data["stage_05_outcomes"] == ["Real-time Visibility", "Faster Decisions", "Higher Margins"]

    outcomes = client.get("/api/outcomes/executive?channel=POS")
    assert outcomes.status_code == 200
    out_data = outcomes.json()
    assert out_data["kpis"]["total_orders"] > 0
    assert out_data["kpis"]["gross_margin_pct"] > 0
    assert len(out_data["by_category"]) > 0

    ai_features = client.get("/api/ai-ready/features")
    assert ai_features.status_code == 200
    assert ai_features.json()["count"] == 25

    ui = client.get("/")
    assert ui.status_code == 200
    assert "LIVE API STREAM" in ui.text
