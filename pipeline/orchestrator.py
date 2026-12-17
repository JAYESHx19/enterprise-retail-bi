"""End-to-End Orchestrator: Stage 01 (Live ELT) -> Stage 02 (Cloud/Local Warehouse) -> Stage 03 (dbt Transform)."""

from __future__ import annotations

import json
from pathlib import Path

from config.settings import DUCKDB_PATH
from ingestion.elt_runner import run_elt_ingestion
from pipeline.transform_runner import run_transformations
from warehouse.client import get_warehouse_inventory


def run_full_pipeline(
    db_path: Path = DUCKDB_PATH,
    mode: str = "live",
    pos_count: int = 250,
    ecom_count: int = 180,
    seed: int = 42,
) -> dict:
    """Execute live ELT ingestion followed by dbt transformation & quality verification."""
    elt_summary = run_elt_ingestion(
        db_path=db_path,
        mode=mode,
        pos_count=pos_count,
        ecom_count=ecom_count,
        seed=seed,
    )
    transform_summary = run_transformations(db_path=db_path)
    warehouse_summary = get_warehouse_inventory(db_path=db_path)

    return {
        "stage_01_elt": elt_summary,
        "stage_02_warehouse": warehouse_summary,
        "stage_03_transform": transform_summary,
    }


if __name__ == "__main__":
    print(json.dumps(run_full_pipeline(mode="live"), indent=2))
