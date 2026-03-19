"""
DAG 01: Locations Full Load
Pattern: Full snapshot from SQLite database
Source: source/databases/swish_ops.db -> locations table
Schedule: Monthly (1st of month, 2 AM)

Ingestion pattern:
    SELECT * FROM locations -> write complete snapshot to bronze
    Each run replaces the previous snapshot for that date.
    _record_hash added for change detection between snapshots.
"""

import sqlite3
from datetime import timedelta

import pandas as pd
import pendulum
from airflow.sdk import dag, task

from common.bronze_utils import (
    build_bronze_path,
    compute_record_hash,
    enrich_metadata,
    generate_batch_id,
    get_config,
    resolve_path,
    write_bronze_parquet,
)
from destination.s3_destination import S3Destination
from common.quality_checks import check_no_null_keys, check_not_empty, check_schema_match
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import LOCATIONS_SOURCE, LOCATIONS_BRONZE, LOCATIONS_S3
from common.ol_extractors import emit_dag01_lineage


@dag(
    schedule="0 2 1 * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "full_load", "sqlite"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_01_locations_full_load():

    @task(inlets=[LOCATIONS_SOURCE])
    def extract(**context):
        """Extract full locations table from SQLite."""
        config = get_config()
        db_path = resolve_path(config["sources"]["locations"]["db_path"])

        conn = sqlite3.connect(str(db_path))
        df = pd.read_sql("SELECT * FROM locations", conn)
        conn.close()

        print(f"Extracted {len(df)} locations from {db_path}")
        return df.to_dict(orient="records")

    @task
    def validate(records: list[dict]):
        """Validate extracted data."""
        df = pd.DataFrame(records)
        check_not_empty(df, "locations_full_load")
        check_no_null_keys(df, ["location_id", "city", "zone"])
        check_schema_match(df, [
            "location_id", "city", "zone", "state", "country",
            "pincode", "latitude", "longitude", "is_active",
            "created_at", "updated_at",
        ], "locations")
        return records

    @task(outlets=[LOCATIONS_BRONZE])
    def enrich_and_load(records: list[dict], **context):
        """Add metadata, compute record hash, write to bronze."""
        config = get_config()
        source_config = config["sources"]["locations"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Compute record hash for change detection between snapshots
        df["_record_hash"] = compute_record_hash(df)

        # Standard metadata enrichment
        batch_id = generate_batch_id("dag_01_locations_full_load", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name=source_config["db_table"],
        )

        # Write to bronze with snapshot partition
        bronze_path = build_bronze_path(
            source_config["table"],
            execution_date,
            partition_style="snapshot",
        )
        output = write_bronze_parquet(df, bronze_path)
        print(f"Loaded {len(df)} rows to {output}")
        return str(output)

    @task(inlets=[LOCATIONS_BRONZE], outlets=[LOCATIONS_S3])
    def push_to_s3(bronze_path: str):
        """Upload locations snapshot to S3."""
        if bronze_path is None:
            return
        s3 = S3Destination()
        s3_uri = s3.push(bronze_path, "locations_full_snapshot")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def emit_lineage():
        """Emit dataset lineage to OpenLineage/Marquez."""
        emit_dag01_lineage()

    # Task flow
    raw = extract()
    validated = validate(raw)
    result = enrich_and_load(validated)
    s3 = push_to_s3(result)
    s3 >> emit_lineage()


dag_01_locations_full_load()
