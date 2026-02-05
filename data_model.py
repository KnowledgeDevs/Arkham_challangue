"""
Data Model - EIA Nuclear Outages Pipeline
Multi-layer ELT: Bronze (raw) -> Silver (clean) -> Gold (aggregated)
4 tables with incremental processing and data integrity.

Author: Kevin - Data Tech Lead
"""

import os
import uuid
import hashlib
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Tuple, List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import write_deltalake, DeltaTable
from dotenv import load_dotenv

from eia_nuclear_pipeline import EIANuclearPipeline

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# =============================================================================
# SCHEMA DEFINITIONS (PyArrow)
# =============================================================================

INGESTION_LOG_SCHEMA = pa.schema([
    pa.field("batch_id",          pa.string(), nullable=False),
    pa.field("source_start_date", pa.string(), nullable=False),
    pa.field("source_end_date",   pa.string(), nullable=False),
    pa.field("rows_fetched",      pa.int64(),  nullable=False),
    pa.field("rows_loaded",       pa.int64(),  nullable=False),
    pa.field("status",            pa.string(), nullable=False),
    pa.field("started_at",        pa.string(), nullable=False),
    pa.field("completed_at",      pa.string(), nullable=True),
    pa.field("error_message",     pa.string(), nullable=True),
])

BRONZE_SCHEMA = pa.schema([
    pa.field("row_id",              pa.string(), nullable=False),
    pa.field("batch_id",            pa.string(), nullable=False),
    pa.field("period",              pa.string(), nullable=True),
    pa.field("capacity",            pa.string(), nullable=True),
    pa.field("outage",              pa.string(), nullable=True),
    pa.field("percentOutage",       pa.string(), nullable=True),
    pa.field("capacity-units",      pa.string(), nullable=True),
    pa.field("outage-units",        pa.string(), nullable=True),
    pa.field("percentOutage-units", pa.string(), nullable=True),
    pa.field("ingested_at",         pa.string(), nullable=False),
])

SILVER_SCHEMA = pa.schema([
    pa.field("period",                pa.string(),  nullable=False),
    pa.field("capacity_mw",           pa.float64(), nullable=False),
    pa.field("outage_mw",             pa.float64(), nullable=False),
    pa.field("percent_outage",        pa.float64(), nullable=False),
    pa.field("available_capacity_mw", pa.float64(), nullable=False),
    pa.field("last_batch_id",         pa.string(),  nullable=False),
    pa.field("updated_at",            pa.string(),  nullable=False),
])

GOLD_SCHEMA = pa.schema([
    pa.field("year_month",                pa.string(),  nullable=False),
    pa.field("avg_capacity_mw",           pa.float64(), nullable=False),
    pa.field("avg_outage_mw",             pa.float64(), nullable=False),
    pa.field("max_outage_mw",             pa.float64(), nullable=False),
    pa.field("min_outage_mw",             pa.float64(), nullable=False),
    pa.field("avg_percent_outage",        pa.float64(), nullable=False),
    pa.field("max_percent_outage",        pa.float64(), nullable=False),
    pa.field("avg_available_capacity_mw", pa.float64(), nullable=False),
    pa.field("total_days_reported",       pa.int64(),   nullable=False),
    pa.field("last_batch_id",             pa.string(),  nullable=False),
    pa.field("updated_at",               pa.string(),  nullable=False),
])


# =============================================================================
# ER DIAGRAM GENERATOR
# =============================================================================

def generate_er_diagram(output_path: str = "er_diagram.png"):
    """Generate a visual ER diagram with matplotlib and save as PNG."""
    import matplotlib.pyplot as plt
    import matplotlib.patches as mpatches

    fig, ax = plt.subplots(1, 1, figsize=(14, 11))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 11)
    ax.axis('off')
    fig.patch.set_facecolor('white')

    title_style = dict(fontsize=10, fontweight='bold', fontfamily='monospace', color='white')
    col_style = dict(fontsize=7.5, fontfamily='monospace', va='top', color='#1a1a2e')
    pk_style = dict(fontsize=7.5, fontfamily='monospace', va='top', color='#e63946', fontweight='bold')

    def draw_table(x, y, w, h, name, columns, color):
        # Table body
        body = mpatches.FancyBboxPatch(
            (x, y - h), w, h,
            boxstyle="round,pad=0.05", facecolor='#f8f9fa',
            edgecolor=color, linewidth=2
        )
        ax.add_patch(body)
        # Header
        header = mpatches.FancyBboxPatch(
            (x, y - 0.45), w, 0.45,
            boxstyle="round,pad=0.05", facecolor=color,
            edgecolor=color, linewidth=2
        )
        ax.add_patch(header)
        ax.text(x + w / 2, y - 0.22, name, ha='center', va='center', **title_style)
        # Columns
        for i, (col_name, col_type, is_pk) in enumerate(columns):
            yc = y - 0.65 - i * 0.28
            prefix = "PK " if is_pk else "FK " if "FK" in col_type else "   "
            style = pk_style if is_pk else col_style
            label = f"{prefix}{col_name}"
            ax.text(x + 0.15, yc, label, **style)
            ax.text(x + w - 0.15, yc, col_type.replace("FK ", ""), ha='right',
                    fontsize=7, fontfamily='monospace', va='top', color='#6c757d')

    # -- ingestion_log (top center) --
    draw_table(4.5, 10.5, 5, 3.2, "ingestion_log", [
        ("batch_id",          "string  PK", True),
        ("source_start_date", "string",     False),
        ("source_end_date",   "string",     False),
        ("rows_fetched",      "int64",      False),
        ("rows_loaded",       "int64",      False),
        ("status",            "string",     False),
        ("started_at",        "string",     False),
        ("completed_at",      "string?",    False),
        ("error_message",     "string?",    False),
    ], '#2b2d42')

    # -- bronze (bottom left) --
    draw_table(0.2, 6.2, 4.3, 3.4, "bronze_nuclear_outages", [
        ("row_id",            "string  PK", True),
        ("batch_id",          "FK string",  False),
        ("period",            "string",     False),
        ("capacity",          "string",     False),
        ("outage",            "string",     False),
        ("percentOutage",     "string",     False),
        ("capacity-units",    "string",     False),
        ("outage-units",      "string",     False),
        ("percentOutage-units","string",    False),
        ("ingested_at",       "string",     False),
    ], '#e63946')

    # -- silver (bottom center) --
    draw_table(5.0, 6.2, 4.0, 2.6, "silver_nuclear_outages", [
        ("period",              "string  PK", True),
        ("capacity_mw",         "float64",    False),
        ("outage_mw",           "float64",    False),
        ("percent_outage",      "float64",    False),
        ("available_capacity_mw","float64",   False),
        ("last_batch_id",       "FK string",  False),
        ("updated_at",          "string",     False),
    ], '#457b9d')

    # -- gold (bottom right) --
    draw_table(9.5, 6.2, 4.3, 3.6, "gold_monthly_summary", [
        ("year_month",           "string  PK", True),
        ("avg_capacity_mw",      "float64",    False),
        ("avg_outage_mw",        "float64",    False),
        ("max_outage_mw",        "float64",    False),
        ("min_outage_mw",        "float64",    False),
        ("avg_percent_outage",   "float64",    False),
        ("max_percent_outage",   "float64",    False),
        ("avg_available_cap_mw", "float64",    False),
        ("total_days_reported",  "int64",      False),
        ("last_batch_id",        "FK string",  False),
        ("updated_at",           "string",     False),
    ], '#1d3557')

    # -- Relationship lines --
    line_style = dict(color='#2b2d42', linewidth=1.5, linestyle='--')
    # ingestion_log -> bronze
    ax.annotate('', xy=(2.4, 6.2), xytext=(5.5, 7.3),
                arrowprops=dict(arrowstyle='->', **line_style))
    ax.text(3.2, 6.95, '1 : N', fontsize=8, fontfamily='monospace', color='#2b2d42',
            ha='center', fontstyle='italic')

    # ingestion_log -> silver
    ax.annotate('', xy=(7.0, 6.2), xytext=(7.0, 7.3),
                arrowprops=dict(arrowstyle='->', **line_style))
    ax.text(7.35, 6.75, '1 : N', fontsize=8, fontfamily='monospace', color='#2b2d42',
            ha='center', fontstyle='italic')

    # ingestion_log -> gold
    ax.annotate('', xy=(11.6, 6.2), xytext=(8.5, 7.3),
                arrowprops=dict(arrowstyle='->', **line_style))
    ax.text(10.5, 6.95, '1 : N', fontsize=8, fontfamily='monospace', color='#2b2d42',
            ha='center', fontstyle='italic')

    # silver -> gold (data flow)
    ax.annotate('', xy=(9.5, 4.5), xytext=(9.0, 4.5),
                arrowprops=dict(arrowstyle='->', color='#457b9d', linewidth=2))
    ax.text(9.25, 4.75, 'aggregates', fontsize=7, fontfamily='monospace',
            color='#457b9d', ha='center', fontstyle='italic')

    # -- Layer labels --
    layer_style = dict(fontsize=9, fontweight='bold', fontfamily='monospace',
                       ha='center', color='#6c757d', fontstyle='italic')
    ax.text(2.35, 2.55, 'BRONZE (Raw)', **layer_style)
    ax.text(7.0, 3.35, 'SILVER (Clean)', **layer_style)
    ax.text(11.65, 2.35, 'GOLD (Aggregated)', **layer_style)
    ax.text(7.0, 10.8, 'CONTROL', **layer_style)

    # -- Title --
    ax.text(7, 11.0, 'ER Diagram - EIA Nuclear Outages Data Model',
            ha='center', va='bottom', fontsize=13, fontweight='bold',
            fontfamily='monospace', color='#1a1a2e')

    fig.tight_layout()
    fig.savefig(output_path, dpi=150, bbox_inches='tight',
                facecolor='white', edgecolor='none')
    plt.close(fig)
    logger.info(f"ER diagram saved to: {output_path}")


# =============================================================================
# ELT TRANSFORMATIONS
# =============================================================================

def transform_to_bronze(raw_df: pd.DataFrame, batch_id: str) -> pd.DataFrame:
    """Add ingestion metadata to raw API data. No type changes."""
    now = datetime.utcnow().isoformat()
    bronze = raw_df.copy()
    bronze["batch_id"] = batch_id
    bronze["ingested_at"] = now
    bronze["row_id"] = bronze.apply(
        lambda r: hashlib.sha256(f"{batch_id}|{r['period']}".encode()).hexdigest(),
        axis=1
    )
    return bronze[["row_id", "batch_id", "period", "capacity", "outage",
                    "percentOutage", "capacity-units", "outage-units",
                    "percentOutage-units", "ingested_at"]]


def transform_to_silver(bronze_df: pd.DataFrame, batch_id: str) -> pd.DataFrame:
    """Type-cast, validate, derive columns. Prepare for upsert by period."""
    now = datetime.utcnow().isoformat()
    silver = pd.DataFrame()
    silver["period"] = bronze_df["period"].copy()
    silver["capacity_mw"] = pd.to_numeric(bronze_df["capacity"], errors="coerce")
    silver["outage_mw"] = pd.to_numeric(bronze_df["outage"], errors="coerce")
    silver["percent_outage"] = pd.to_numeric(bronze_df["percentOutage"], errors="coerce")
    silver["available_capacity_mw"] = silver["capacity_mw"] - silver["outage_mw"]
    silver["last_batch_id"] = batch_id
    silver["updated_at"] = now
    # Drop rows where type conversion failed
    silver = silver.dropna(subset=["period", "capacity_mw", "outage_mw", "percent_outage"])
    # Deduplicate within batch: keep last per period
    silver = silver.drop_duplicates(subset=["period"], keep="last")
    return silver


def transform_to_gold(silver_df: pd.DataFrame, batch_id: str) -> pd.DataFrame:
    """Aggregate silver data to monthly granularity."""
    now = datetime.utcnow().isoformat()
    df = silver_df.copy()
    df["year_month"] = pd.to_datetime(df["period"]).dt.strftime("%Y-%m")

    gold = df.groupby("year_month").agg(
        avg_capacity_mw=("capacity_mw", "mean"),
        avg_outage_mw=("outage_mw", "mean"),
        max_outage_mw=("outage_mw", "max"),
        min_outage_mw=("outage_mw", "min"),
        avg_percent_outage=("percent_outage", "mean"),
        max_percent_outage=("percent_outage", "max"),
        avg_available_capacity_mw=("available_capacity_mw", "mean"),
        total_days_reported=("period", "count"),
    ).reset_index()

    gold["last_batch_id"] = batch_id
    gold["updated_at"] = now
    return gold


# =============================================================================
# INCREMENTAL PROCESSING
# =============================================================================

def get_incremental_window(ingestion_log_path: str) -> Tuple[str, str]:
    """Query ingestion_log for the last successful end_date. Returns (start, end)."""
    today = datetime.utcnow().strftime("%Y-%m-%d")
    try:
        dt = DeltaTable(ingestion_log_path)
        log_df = dt.to_pandas()
        completed = log_df[log_df["status"] == "completed"]
        if completed.empty:
            return ("2007-01-01", today)
        last_end = completed["source_end_date"].max()
        next_start = (pd.to_datetime(last_end) + timedelta(days=1)).strftime("%Y-%m-%d")
        return (next_start, today)
    except Exception:
        return ("2007-01-01", today)


# =============================================================================
# DATA WRITERS
# =============================================================================

def write_bronze(bronze_df: pd.DataFrame, batch_id: str, bronze_dir: str):
    """Append a new Parquet file to the bronze directory."""
    Path(bronze_dir).mkdir(parents=True, exist_ok=True)
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"batch_{batch_id[:8]}_{ts}.parquet"
    table = pa.Table.from_pandas(bronze_df, schema=BRONZE_SCHEMA, preserve_index=False)
    pq.write_table(table, f"{bronze_dir}/{filename}", compression="snappy")
    logger.info(f"Bronze written: {bronze_dir}/{filename} ({len(bronze_df)} rows)")


def upsert_silver(silver_df: pd.DataFrame, silver_path: str):
    """Merge new silver data into the silver Delta table by period."""
    silver_table = pa.Table.from_pandas(silver_df, schema=SILVER_SCHEMA, preserve_index=False)
    try:
        dt = DeltaTable(silver_path)
        (
            dt.merge(
                source=silver_table,
                predicate="s.period = t.period",
                source_alias="s",
                target_alias="t",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        logger.info(f"Silver upserted: {len(silver_df)} rows merged")
    except Exception:
        write_deltalake(silver_path, silver_table, mode="error")
        logger.info(f"Silver created: {silver_path} ({len(silver_df)} rows)")


def recalculate_gold(silver_path: str, affected_periods: list, batch_id: str, gold_path: str):
    """Recalculate gold aggregations for months that had data changes."""
    affected_months = set()
    for p in affected_periods:
        ym = pd.to_datetime(p).strftime("%Y-%m")
        affected_months.add(ym)

    silver_dt = DeltaTable(silver_path)
    full_silver = silver_dt.to_pandas()
    full_silver["year_month"] = pd.to_datetime(full_silver["period"]).dt.strftime("%Y-%m")
    affected_silver = full_silver[full_silver["year_month"].isin(affected_months)]

    if affected_silver.empty:
        logger.info("Gold: no affected months to recalculate")
        return

    gold_df = transform_to_gold(affected_silver, batch_id)
    gold_table = pa.Table.from_pandas(gold_df, schema=GOLD_SCHEMA, preserve_index=False)

    try:
        dt = DeltaTable(gold_path)
        (
            dt.merge(
                source=gold_table,
                predicate="s.year_month = t.year_month",
                source_alias="s",
                target_alias="t",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        logger.info(f"Gold upserted: {len(gold_df)} months recalculated")
    except Exception:
        write_deltalake(gold_path, gold_table, mode="error")
        logger.info(f"Gold created: {gold_path} ({len(gold_df)} months)")


# =============================================================================
# INGESTION LOG MANAGEMENT
# =============================================================================

def create_batch_record(batch_id: str, start_date: str, end_date: str,
                        ingestion_log_path: str):
    """Create an ingestion_log record with status 'running'."""
    record = pd.DataFrame([{
        "batch_id": batch_id,
        "source_start_date": start_date,
        "source_end_date": end_date,
        "rows_fetched": 0,
        "rows_loaded": 0,
        "status": "running",
        "started_at": datetime.utcnow().isoformat(),
        "completed_at": None,
        "error_message": None,
    }])
    table = pa.Table.from_pandas(record, schema=INGESTION_LOG_SCHEMA, preserve_index=False)
    try:
        DeltaTable(ingestion_log_path)
        write_deltalake(ingestion_log_path, table, mode="append")
    except Exception:
        write_deltalake(ingestion_log_path, table, mode="error")
    logger.info(f"Batch {batch_id[:8]} registered (running)")


def update_batch_status(ingestion_log_path: str, batch_id: str,
                        rows_fetched: int, rows_loaded: int,
                        status: str, error_message: Optional[str] = None):
    """Update the ingestion_log record for this batch."""
    update_record = pa.table({
        "batch_id": [batch_id],
        "rows_fetched": [rows_fetched],
        "rows_loaded": [rows_loaded],
        "status": [status],
        "completed_at": [datetime.utcnow().isoformat()],
        "error_message": [error_message],
    })
    dt = DeltaTable(ingestion_log_path)
    (
        dt.merge(
            source=update_record,
            predicate="s.batch_id = t.batch_id",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update({
            "rows_fetched": "s.rows_fetched",
            "rows_loaded": "s.rows_loaded",
            "status": "s.status",
            "completed_at": "s.completed_at",
            "error_message": "s.error_message",
        })
        .execute()
    )
    logger.info(f"Batch {batch_id[:8]} updated -> {status}")


# =============================================================================
# PIPELINE ORCHESTRATOR
# =============================================================================

def run_pipeline(output_dir: str = "./data"):
    """
    Full incremental ELT pipeline:
    1. Determine incremental window from ingestion_log
    2. Create batch record (running)
    3. Fetch raw data from EIA API
    4. Write Bronze (append parquet)
    5. Transform and upsert Silver (Delta merge by period)
    6. Recalculate Gold for affected months (Delta merge by year_month)
    7. Update batch record (completed/failed)
    """
    batch_id = str(uuid.uuid4())
    paths = {
        "ingestion_log": f"{output_dir}/ingestion_log",
        "bronze": f"{output_dir}/bronze_nuclear_outages",
        "silver": f"{output_dir}/silver_nuclear_outages",
        "gold": f"{output_dir}/gold_monthly_summary",
    }

    try:
        # Step 1: Incremental window
        start_date, end_date = get_incremental_window(paths["ingestion_log"])
        logger.info(f"Incremental window: {start_date} -> {end_date}")

        if start_date > end_date:
            logger.info("No new data to process (start > end)")
            return

        # Step 2: Register batch
        create_batch_record(batch_id, start_date, end_date, paths["ingestion_log"])

        # Step 3: Fetch from API
        pipeline = EIANuclearPipeline(output_dir=output_dir)
        raw_df = pipeline.fetch_nuclear_outages(
            frequency="daily",
            start_date=start_date,
            end_date=end_date,
            max_rows=10000
        )

        if raw_df.empty:
            update_batch_status(paths["ingestion_log"], batch_id, 0, 0, "completed")
            logger.info("No data returned from API")
            return

        logger.info(f"Fetched {len(raw_df)} rows from API")

        # Step 4: Bronze (append raw)
        bronze_df = transform_to_bronze(raw_df, batch_id)
        write_bronze(bronze_df, batch_id, paths["bronze"])

        # Step 5: Silver (upsert typed)
        silver_df = transform_to_silver(bronze_df, batch_id)
        upsert_silver(silver_df, paths["silver"])

        # Step 6: Gold (reaggregate affected months)
        affected_periods = silver_df["period"].tolist()
        recalculate_gold(paths["silver"], affected_periods, batch_id, paths["gold"])

        # Step 7: Success
        update_batch_status(
            paths["ingestion_log"], batch_id,
            rows_fetched=len(raw_df), rows_loaded=len(bronze_df),
            status="completed"
        )
        logger.info("Pipeline completed successfully")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        try:
            update_batch_status(
                paths["ingestion_log"], batch_id,
                rows_fetched=0, rows_loaded=0,
                status="failed", error_message=str(e)
            )
        except Exception:
            logger.error("Could not update batch status after failure")
        raise


# =============================================================================
# MAIN
# =============================================================================

if __name__ == "__main__":
    print("=" * 60)
    print("EIA Nuclear Outages - Data Model & ELT Pipeline")
    print("=" * 60)

    # Generate ER diagram
    print("\n[1/2] Generating ER diagram...")
    generate_er_diagram("er_diagram.png")

    # Run incremental pipeline
    print("\n[2/2] Running incremental ELT pipeline...")
    run_pipeline("./data")

    # Show summary
    print("\n" + "=" * 60)
    print("RESULTS SUMMARY")
    print("=" * 60)

    tables = {
        "ingestion_log":          "./data/ingestion_log",
        "silver_nuclear_outages": "./data/silver_nuclear_outages",
        "gold_monthly_summary":   "./data/gold_monthly_summary",
    }
    for name, path in tables.items():
        try:
            dt = DeltaTable(path)
            df = dt.to_pandas()
            print(f"\n  {name}:")
            print(f"    Rows:    {len(df)}")
            print(f"    Columns: {df.columns.tolist()}")
            print(f"    Version: {dt.version()}")
        except Exception as e:
            print(f"\n  {name}: not available ({e})")

    bronze_dir = Path("./data/bronze_nuclear_outages")
    if bronze_dir.exists():
        files = list(bronze_dir.glob("*.parquet"))
        total_rows = sum(pq.read_table(str(f)).num_rows for f in files)
        print(f"\n  bronze_nuclear_outages:")
        print(f"    Files:   {len(files)}")
        print(f"    Rows:    {total_rows}")
