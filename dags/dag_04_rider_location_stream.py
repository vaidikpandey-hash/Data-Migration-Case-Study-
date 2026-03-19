"""
DAG 04: Rider Location Stream (Simulated Micro-Batch)
Pattern: CSV file consumption simulating Kafka micro-batch landing
Source: source/streaming/rider_gps/*.csv
Schedule: Every 15 minutes (Kafka consumes continuously, DAG pulls micro-batch)

Ingestion pattern:
    Scan for unprocessed CSV files in the GPS directory.
    Read, validate coordinates, enrich with city zone mapping.
    Fine-grained partitioning (hour/minute_bucket) for high-volume data.
"""

from datetime import timedelta
from pathlib import Path

import pandas as pd
import pendulum
from airflow.sdk import dag, task

from common.bronze_utils import (
    build_bronze_path,
    enrich_metadata,
    generate_batch_id,
    get_config,
    read_processed_files,
    resolve_path,
    write_bronze_parquet,
    write_processed_files,
)
from common.quality_checks import check_no_null_keys, check_not_empty
from common.schema_registry import detect_and_handle_drift
from destination.s3_destination import S3Destination
from common.lineage_datasets import RIDER_GPS_SOURCE, RIDER_LOCATION_BRONZE, RIDER_LOCATION_S3
from common.ol_extractors import emit_dag04_lineage

# Indian coordinate bounds for validation
INDIA_LAT_MIN, INDIA_LAT_MAX = 8.0, 37.0
INDIA_LNG_MIN, INDIA_LNG_MAX = 68.0, 97.0

# Simple city zone lookup by approximate lat/lng
CITY_ZONES = [
    ("Mumbai", 19.076, 72.877, 0.3),
    ("Delhi", 28.613, 77.209, 0.3),
    ("Bangalore", 12.971, 77.594, 0.3),
    ("Hyderabad", 17.385, 78.486, 0.3),
    ("Chennai", 13.082, 80.270, 0.3),
    ("Pune", 18.520, 73.856, 0.3),
    ("Kolkata", 22.572, 88.363, 0.3),
    ("Jaipur", 26.912, 75.787, 0.3),
    ("Ahmedabad", 23.022, 72.571, 0.3),
    ("Lucknow", 26.846, 80.946, 0.3),
]


def _map_city_zone(lat: float, lng: float) -> str:
    """Map GPS coordinates to nearest city zone."""
    for city, clat, clng, radius in CITY_ZONES:
        if abs(lat - clat) < radius and abs(lng - clng) < radius:
            return city
    return "unknown"


@dag(
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "streaming", "csv"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    doc_md=__doc__,
)
def dag_04_rider_location_stream():

    @task
    def detect_new_files():
        """Scan for unprocessed GPS CSV files."""
        config = get_config()
        source_config = config["sources"]["rider_location"]
        stream_dir = resolve_path(source_config["stream_path"])
        table = source_config["table"]

        processed = read_processed_files(table)
        all_files = sorted(stream_dir.glob("*.csv"))
        new_files = [f for f in all_files if f.name not in processed]

        print(f"Found {len(new_files)} new files out of {len(all_files)} total")
        return [str(f) for f in new_files]

    @task(inlets=[RIDER_GPS_SOURCE])
    def extract_and_combine(file_paths: list[str]):
        """Read all new CSV files and concatenate."""
        if not file_paths:
            print("No new files to process")
            return {"records": [], "files": []}

        dfs = []
        for fp in file_paths:
            df = pd.read_csv(fp)
            df["_source_file"] = Path(fp).name
            dfs.append(df)

        combined = pd.concat(dfs, ignore_index=True)
        print(f"Combined {len(combined)} GPS pings from {len(file_paths)} files")
        return {
            "records": combined.to_dict(orient="records"),
            "files": [Path(fp).name for fp in file_paths],
        }

    @task
    def validate(data: dict):
        """Validate GPS data."""
        records = data["records"]
        if not records:
            return data

        df = pd.DataFrame(records)
        check_not_empty(df, "rider_location_stream")
        check_no_null_keys(df, ["rider_id", "latitude", "longitude", "timestamp"])
        return data

    @task(outlets=[RIDER_LOCATION_BRONZE])
    def enrich_and_load(data: dict, **context):
        """Validate coordinates, map to city zones, write to bronze."""
        records = data["records"]
        if not records:
            print("No records to load")
            return {"files": data["files"], "bronze_path": None}

        config = get_config()
        source_config = config["sources"]["rider_location"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Coordinate validation enrichment
        df["_is_valid_coords"] = (
            (df["latitude"] >= INDIA_LAT_MIN)
            & (df["latitude"] <= INDIA_LAT_MAX)
            & (df["longitude"] >= INDIA_LNG_MIN)
            & (df["longitude"] <= INDIA_LNG_MAX)
        )

        invalid_count = (~df["_is_valid_coords"]).sum()
        if invalid_count > 0:
            print(f"WARNING: {invalid_count} GPS pings with invalid coordinates")

        # City zone mapping
        df["_city_zone"] = df.apply(
            lambda row: _map_city_zone(row["latitude"], row["longitude"]),
            axis=1,
        )

        # Standard metadata
        batch_id = generate_batch_id("dag_04_rider_location_stream", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
        )

        # Fine-grained partitioning for high-volume streaming data
        bronze_path = build_bronze_path(
            source_config["table"], execution_date, "minute"
        )
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} GPS pings to {output}")
        return {"files": data["files"], "bronze_path": str(output)}

    @task(inlets=[RIDER_LOCATION_BRONZE], outlets=[RIDER_LOCATION_S3])
    def push_to_s3(load_result: dict):
        """Upload rider GPS data to S3."""
        if not load_result.get("bronze_path"):
            return
        s3 = S3Destination()
        s3_uri = s3.push(load_result["bronze_path"], "rider_location_stream")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def mark_processed(load_result: dict):
        """Track processed files to avoid reprocessing."""
        file_names = load_result.get("files", [])
        if not file_names:
            return

        config = get_config()
        table = config["sources"]["rider_location"]["table"]
        existing = read_processed_files(table)
        updated = existing | set(file_names)
        write_processed_files(table, updated)
        print(f"Marked {len(file_names)} files as processed (total: {len(updated)})")

    @task
    def emit_lineage():
        emit_dag04_lineage()

    # Task flow
    new_files = detect_new_files()
    data = extract_and_combine(new_files)
    validated = validate(data)
    load_result = enrich_and_load(validated)
    s3 = push_to_s3(load_result)
    mark_processed(load_result)
    s3 >> emit_lineage()


dag_04_rider_location_stream()
