"""
REST API - EIA Nuclear Outages (Consumption Layer)
Serves data from the Lakehouse (Silver/Gold Delta tables) via FastAPI.

Endpoints:
  GET  /data    - Query filtered outage data (daily or monthly)
  POST /refresh - Trigger incremental ELT pipeline
  GET  /health  - Health check with table stats

Run: python api.py
Docs: http://localhost:8000/docs
"""

import math
import threading
import logging
from typing import Optional

from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import JSONResponse
import uvicorn
from deltalake import DeltaTable

from data_model import run_pipeline

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

DATA_DIR = "./data"
SILVER_PATH = f"{DATA_DIR}/silver_nuclear_outages"
GOLD_PATH = f"{DATA_DIR}/gold_monthly_summary"
INGESTION_LOG_PATH = f"{DATA_DIR}/ingestion_log"

app = FastAPI(
    title="EIA Nuclear Outages API",
    description="Consumption layer for the EIA Nuclear Outages Lakehouse. "
                "Queries Silver (daily) and Gold (monthly) Delta tables.",
    version="1.0.0",
)

# Track refresh state
_refresh_lock = threading.Lock()
_refresh_running = False


def _read_delta(path: str):
    """Read a Delta table into a pandas DataFrame."""
    dt = DeltaTable(path)
    return dt.to_pandas()


# =========================================================================
# GET /data
# =========================================================================

@app.get("/data", summary="Query outage data", tags=["Data"])
def get_data(
    layer: str = Query(
        "daily",
        description="Data layer: 'daily' (silver) or 'monthly' (gold)",
        pattern="^(daily|monthly)$",
    ),
    start_date: Optional[str] = Query(
        None,
        description="Start date filter (YYYY-MM-DD for daily, YYYY-MM for monthly)",
    ),
    end_date: Optional[str] = Query(
        None,
        description="End date filter (YYYY-MM-DD for daily, YYYY-MM for monthly)",
    ),
    min_outage_mw: Optional[float] = Query(
        None, description="Minimum outage MW (daily layer only)", ge=0,
    ),
    max_outage_mw: Optional[float] = Query(
        None, description="Maximum outage MW (daily layer only)", ge=0,
    ),
    sort: str = Query(
        "desc",
        description="Sort order by period: 'asc' or 'desc'",
        pattern="^(asc|desc)$",
    ),
    page: int = Query(1, description="Page number", ge=1),
    limit: int = Query(50, description="Records per page", ge=1, le=500),
):
    """
    Query the Lakehouse consumption layer.

    - **daily**: Returns cleaned daily records from Silver (period, capacity_mw, outage_mw, etc.)
    - **monthly**: Returns aggregated monthly summaries from Gold (year_month, averages, max, min)
    """
    # Select table path and period column
    if layer == "daily":
        path = SILVER_PATH
        period_col = "period"
        outage_col = "outage_mw"
    else:
        path = GOLD_PATH
        period_col = "year_month"
        outage_col = "avg_outage_mw"

    try:
        df = _read_delta(path)
    except Exception as e:
        raise HTTPException(
            status_code=503,
            detail=f"Table '{layer}' not available. Run /refresh first. ({e})"
        )

    # Drop internal columns from response
    drop_cols = [c for c in ["last_batch_id", "updated_at"] if c in df.columns]
    df = df.drop(columns=drop_cols)

    # -- Apply filters --
    if start_date:
        df = df[df[period_col] >= start_date]
    if end_date:
        df = df[df[period_col] <= end_date]

    if layer == "daily":
        if min_outage_mw is not None:
            df = df[df[outage_col] >= min_outage_mw]
        if max_outage_mw is not None:
            df = df[df[outage_col] <= max_outage_mw]

    # -- Sort --
    ascending = sort == "asc"
    df = df.sort_values(period_col, ascending=ascending).reset_index(drop=True)

    # -- Pagination --
    total_records = len(df)
    total_pages = max(1, math.ceil(total_records / limit))
    offset = (page - 1) * limit
    page_df = df.iloc[offset:offset + limit]

    return {
        "layer": layer,
        "total_records": total_records,
        "page": page,
        "limit": limit,
        "total_pages": total_pages,
        "data": page_df.to_dict(orient="records"),
    }


# =========================================================================
# POST /refresh
# =========================================================================

def _run_refresh():
    """Background worker for the ELT pipeline."""
    global _refresh_running
    try:
        logger.info("Refresh: pipeline started")
        run_pipeline(DATA_DIR)
        logger.info("Refresh: pipeline completed")
    except Exception as e:
        logger.error(f"Refresh: pipeline failed - {e}")
    finally:
        with _refresh_lock:
            _refresh_running = False


@app.post("/refresh", summary="Trigger incremental ELT", tags=["Pipeline"])
def trigger_refresh():
    """
    Trigger the incremental ELT pipeline (Bronze -> Silver -> Gold).

    Runs in the background. Use GET /health to check table state after.
    """
    global _refresh_running
    with _refresh_lock:
        if _refresh_running:
            return JSONResponse(
                status_code=409,
                content={
                    "status": "already_running",
                    "message": "A refresh is already in progress",
                },
            )
        _refresh_running = True

    thread = threading.Thread(target=_run_refresh, daemon=True)
    thread.start()

    return {
        "status": "started",
        "message": "Incremental pipeline started in background",
    }


# =========================================================================
# GET /health
# =========================================================================

@app.get("/health", summary="Health check", tags=["System"])
def health_check():
    """
    Returns table availability, row counts, and last ingestion date.
    """
    result = {"status": "healthy"}

    # Silver
    try:
        dt = DeltaTable(SILVER_PATH)
        silver_df = dt.to_pandas()
        result["silver_rows"] = len(silver_df)
    except Exception:
        result["silver_rows"] = 0
        result["status"] = "degraded"

    # Gold
    try:
        dt = DeltaTable(GOLD_PATH)
        gold_df = dt.to_pandas()
        result["gold_rows"] = len(gold_df)
    except Exception:
        result["gold_rows"] = 0
        result["status"] = "degraded"

    # Last ingestion
    try:
        dt = DeltaTable(INGESTION_LOG_PATH)
        log_df = dt.to_pandas()
        completed = log_df[log_df["status"] == "completed"]
        if not completed.empty:
            result["last_ingestion"] = completed["source_end_date"].max()
            result["total_batches"] = len(completed)
    except Exception:
        result["last_ingestion"] = None

    with _refresh_lock:
        result["refresh_running"] = _refresh_running

    return result


# =========================================================================
# Main
# =========================================================================

if __name__ == "__main__":
    print("=" * 60)
    print("EIA Nuclear Outages API")
    print("=" * 60)
    print("  Endpoints:")
    print("    GET  /data    - Query outage data (daily/monthly)")
    print("    POST /refresh - Trigger incremental ELT pipeline")
    print("    GET  /health  - Health check")
    print("    GET  /docs    - Interactive Swagger UI")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=8000)
