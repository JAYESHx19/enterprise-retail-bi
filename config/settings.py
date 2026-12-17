"""Centralized configuration for the Real-Time Enterprise Retail BI Architecture."""

from pathlib import Path
import os

BASE_DIR = Path(__file__).resolve().parent.parent

# Load .env file if present (without overriding existing shell env vars)
_ENV_FILE = BASE_DIR / ".env"
if _ENV_FILE.exists():
    for _line in _ENV_FILE.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if not _line or _line.startswith("#") or "=" not in _line:
            continue
        _k, _v = _line.split("=", 1)
        os.environ.setdefault(_k.strip(), _v.strip())
DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
EXPORTS_DIR = DATA_DIR / "exports"
WAREHOUSE_DIR = BASE_DIR / "warehouse"
DBT_DIR = BASE_DIR / "dbt_retail"

# Warehouse Target: duckdb | motherduck | snowflake | bigquery | databricks
WAREHOUSE_TARGET = os.getenv("WAREHOUSE_TARGET", "duckdb").lower()
DUCKDB_PATH = Path(os.getenv("DUCKDB_PATH", str(WAREHOUSE_DIR / "retail_dw.duckdb")))
MOTHERDUCK_TOKEN = os.getenv("MOTHERDUCK_TOKEN", "")
MOTHERDUCK_DB = os.getenv("MOTHERDUCK_DB", "retail_dw")

# Real-World Retail Dataset & Live FX API (Stage 01)
REAL_RETAIL_DATASET_URL = os.getenv(
    "REAL_RETAIL_DATASET_URL",
    "https://raw.githubusercontent.com/databricks/Spark-The-Definitive-Guide/master/data/retail-data/all/online-retail-dataset.csv",
)
REAL_RETAIL_CACHE_PATH = RAW_DATA_DIR / "online_retail_real.csv"
LIVE_FX_API = os.getenv("LIVE_FX_API", "https://open.er-api.com/v6/latest/USD")

# Real-Time Streaming Settings
STREAM_POLL_SECONDS = int(os.getenv("STREAM_POLL_SECONDS", "20"))
STREAM_BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", "3500"))
STREAM_ENABLED = os.getenv("STREAM_ENABLED", "true").lower() == "true"

API_HOST = os.getenv("API_HOST", "127.0.0.1")
API_PORT = int(os.getenv("API_PORT", "8000"))
