"""
DAG 02: Orders Incremental Load
Pattern: Timestamp-based watermark from SQLite database
Source: source/databases/swish_orders.db -> orders table
Schedule: Every 30 minutes

Ingestion pattern:
    SELECT * FROM orders WHERE updated_at > last_watermark
    Only new/updated orders are loaded each run.
    _is_late_arriving flag added for data quality monitoring.
"""

import sqlite3
from datetime import datetime, timedelta, timezone

import pandas as pd
import pendulum
from airflow.sdk import dag, task

from common.bronze_utils import (
    build_bronze_path,
    enrich_metadata,
    generate_batch_id,
    get_config,
    read_watermark,
    resolve_path,
    write_bronze_parquet,
    write_watermark,
)
from destination.s3_destination import S3Destination
from common.quality_checks import check_no_null_keys, check_not_empty, check_row_count_range
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import ORDERS_SOURCE, ORDERS_BRONZE, ORDERS_S3
from common.ol_extractors import emit_dag02_lineage


@dag(
    schedule="*/30 * * * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "incremental", "sqlite"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_02_orders_incremental():

    @task
    def get_watermark():
        """Read last high-watermark for incremental extraction."""
        config = get_config()
        table = config["sources"]["orders"]["table"]
        wm = read_watermark(table)
        if wm is None:
            # First run: use a date far in the past
            wm = "2000-01-01T00:00:00"
            print(f"No previous watermark found. Using default: {wm}")
        else:
            print(f"Last watermark: {wm}")
        return wm

    @task(inlets=[ORDERS_SOURCE])
    def extract(watermark: str):
        """Extract orders updated after the watermark."""
        config = get_config()
        db_path = resolve_path(config["sources"]["orders"]["db_path"])

        conn = sqlite3.connect(str(db_path))
        query = "SELECT * FROM orders WHERE updated_at > ? ORDER BY updated_at"
        df = pd.read_sql(query, conn, params=[watermark])
        conn.close()

        print(f"Extracted {len(df)} orders since watermark {watermark}")
        return df.to_dict(orient="records")

    @task
    def validate(records: list[dict]):
        """Validate incremental data."""
        df = pd.DataFrame(records)
        if df.empty:
            print("No new orders to process")
            return records
        check_not_empty(df, "orders_incremental")
        check_no_null_keys(df, ["order_id", "user_id", "restaurant_id"])
        check_row_count_range(df, 1, 10000, "orders_incremental")
        return records

    @task(outlets=[ORDERS_BRONZE])
    def enrich_and_load(records: list[dict], **context):
        """Add metadata, flag late-arriving records, write to bronze."""
        df = pd.DataFrame(records)
        if df.empty:
            print("No records to load")
            return {"rows": 0, "max_watermark": None, "bronze_path": None}

        config = get_config()
        source_config = config["sources"]["orders"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = detect_and_handle_drift(df, source_config["table"])

        # Enrich: flag late-arriving orders (created_at > 24h before ingestion)
        now = pd.Timestamp.now(tz="UTC")
        df["created_at_dt"] = pd.to_datetime(df["created_at"], utc=True)
        df["_is_late_arriving"] = (
            (now - df["created_at_dt"]).dt.total_seconds() > 86400
        )
        df = df.drop(columns=["created_at_dt"])

        # Standard metadata
        batch_id = generate_batch_id("dag_02_orders_incremental", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name=source_config["db_table"],
        )

        # Write to bronze
        bronze_path = build_bronze_path(source_config["table"], execution_date)
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} rows to {output}")

        # Return max watermark + bronze path for S3 upload
        max_wm = df["updated_at"].max()
        return {"rows": len(df), "max_watermark": max_wm, "bronze_path": str(output)}

    @task(inlets=[ORDERS_BRONZE], outlets=[ORDERS_S3])
    def push_to_s3(load_result: dict):
        """Upload bronze parquet to S3."""
        if load_result["bronze_path"] is None:
            print("No data to push to S3")
            return
        s3 = S3Destination()
        s3_uri = s3.push(load_result["bronze_path"], "orders_incremental")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def update_wm(load_result: dict):
        """Update watermark to max updated_at from this batch."""
        if load_result["max_watermark"] is None:
            print("No new watermark to write")
            return
        config = get_config()
        table = config["sources"]["orders"]["table"]
        write_watermark(table, load_result["max_watermark"])
        print(f"Watermark updated to {load_result['max_watermark']}")

    @task
    def emit_lineage():
        emit_dag02_lineage()

    # Task flow
    wm = get_watermark()
    raw = extract(wm)
    validated = validate(raw)
    result = enrich_and_load(validated)
    s3 = push_to_s3(result)
    update_wm(result)
    s3 >> emit_lineage()


dag_02_orders_incremental()
