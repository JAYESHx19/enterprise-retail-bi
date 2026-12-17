# The Enterprise Retail BI Architecture

> **A modern data stack for high-velocity retail intelligence.**

This repository implements an end-to-end, runnable **Enterprise Retail BI Architecture** modeled directly after the 5-stage modern data stack:

| Stage | Layer | Implementation in This Repo |
| :--- | :--- | :--- |
| **01** | **Data Ingestion (ELT)** | `ingestion/sources.py` & `ingestion/elt_runner.py` — Automated near-real-time pipelines extracting **POS**, **ERP**, **eCommerce**, and **Other Sources (Loyalty CRM)** into `data/raw/*.jsonl` and `raw.*` warehouse tables with batch audit metadata. |
| **02** | **Cloud Data Warehouse** | `warehouse/retail_dw.duckdb` (local analytical lakehouse) + `warehouse/profiles.yml` & `warehouse/ddl/cloud_warehouse_ddl.sql` configured for **Snowflake**, **Google BigQuery**, and **Databricks**. |
| **03** | **Transformation Layer (dbt)** | `dbt_retail/` (`staging` views, `intermediate` joins, `mart` star-schema tables + data quality tests) & `pipeline/transform_runner.py` executing the full SQL DAG and 7 quality assertions. |
| **04** | **Activation & Visualization** | `api/main.py` (FastAPI analytics & AI-ready feature API), `dashboard/index.html` (AQe-style interactive BI UI), `bi/looker/` (LookML), and `bi/powerbi/` (DAX measures). |
| **05** | **Outcomes** | **Real-time Visibility** (omnichannel revenue trends), **Faster Decisions** (ERP stockout/reorder alerts), and **Higher Margins** (category & SKU gross margin analytics). |

## Quickstart

1. **Create & activate virtual environment**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\pip.exe install -r requirements.txt
   ```

2. **Run Stage 01–03 Pipeline (ELT + Warehouse + dbt Transformations)**
   ```powershell
   .\.venv\Scripts\python.exe -m pipeline.orchestrator
   ```

3. **Run Automated Tests**
   ```powershell
   .\.venv\Scripts\pytest.exe -v
   ```

4. **Launch Stage 04–05 Live BI Dashboard & API**
   ```powershell
   .\.venv\Scripts\uvicorn.exe api.main:app --host 127.0.0.1 --port 8000
   ```
   Open [http://127.0.0.1:8000](http://127.0.0.1:8000) in your browser.
