"""
DAG 09: Marketing Events with Branching
Pattern: Excel ingestion with conditional execution (@task.branch)
Source: source/excel/marketing_events.xlsx (sheet: all_events)
Schedule: Monthly (1st of month, 5 AM)

Ingestion pattern:
    Read events from Excel. Branch based on whether upcoming events exist.
    If upcoming events: enrich with _is_upcoming, _is_expired, _overlap_flag.
    If no upcoming events: skip load, log summary only.
    Demonstrates Airflow branching and trigger rules.
    
"""

from datetime import datetime, timedelta

import pandas as pd
import pendulum
from airflow.sdk import dag, task

from common.bronze_utils import (
    build_bronze_path,
    enrich_metadata,
    generate_batch_id,
    get_config,
    resolve_path,
    write_bronze_parquet,
)
from destination.s3_destination import S3Destination
from common.quality_checks import check_date_order, check_no_null_keys, check_not_empty
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import MARKETING_EVENTS_SOURCE, MARKETING_EVENTS_BRONZE, MARKETING_EVENTS_S3
from common.ol_extractors import emit_dag09_lineage


@dag(
    schedule="0 5 1 * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "excel", "events", "branching"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_09_marketing_events():

    @task(inlets=[MARKETING_EVENTS_SOURCE])
    def extract():
        """Read all marketing events from Excel."""
        config = get_config()
        source_config = config["sources"]["marketing_events"]
        excel_path = resolve_path(source_config["excel_path"])
        sheet = source_config["sheet_name"]

        df = pd.read_excel(excel_path, sheet_name=sheet)
        print(f"Extracted {len(df)} marketing events from {excel_path}")
        return df.to_dict(orient="records")

    @task.branch
    def check_upcoming_events(records: list[dict]):
        """Branch: process only if there are upcoming events."""
        df = pd.DataFrame(records)
        today = datetime.now().date()
        df["end_date"] = pd.to_datetime(df["end_date"])

        upcoming_count = (df["end_date"].dt.date >= today).sum()
        print(f"Found {upcoming_count} upcoming/active events out of {len(df)} total")

        if upcoming_count > 0:
            return "enrich_and_load"
        else:
            return "skip_load"

    @task(outlets=[MARKETING_EVENTS_BRONZE, MARKETING_EVENTS_S3])
    def enrich_and_load(records: list[dict], **context):
        """Enrich with temporal flags and overlap detection, write to bronze."""
        config = get_config()
        source_config = config["sources"]["marketing_events"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])
        today = datetime.now().date()

        # Parse dates
        df["start_date"] = pd.to_datetime(df["start_date"])
        df["end_date"] = pd.to_datetime(df["end_date"])

        # Temporal enrichment
        df["_is_upcoming"] = df["start_date"].dt.date > today
        df["_is_expired"] = df["end_date"].dt.date < today
        df["_is_active"] = (
            (df["start_date"].dt.date <= today) & (df["end_date"].dt.date >= today)
        )

        # Overlap detection: flag events that overlap in the same city
        overlap_flags = []
        for idx, row in df.iterrows():
            cities = str(row.get("target_cities", "")).split(", ")
            overlapping = False
            for idx2, row2 in df.iterrows():
                if idx == idx2:
                    continue
                cities2 = str(row2.get("target_cities", "")).split(", ")
                common_cities = set(cities) & set(cities2)
                if common_cities:
                    # Check date overlap
                    if (row["start_date"] <= row2["end_date"] and
                            row["end_date"] >= row2["start_date"]):
                        overlapping = True
                        break
            overlap_flags.append(overlapping)

        df["_overlap_flag"] = overlap_flags
        overlap_count = sum(overlap_flags)
        print(f"Detected {overlap_count} events with city/date overlaps")

        # Validate
        check_not_empty(df, "marketing_events")
        check_no_null_keys(df, ["event_id", "event_name"])
        check_date_order(df, "start_date", "end_date", "marketing_events")

        # Standard metadata
        batch_id = generate_batch_id("dag_09_marketing_events", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="marketing_events.xlsx",
        )

        # Write to bronze
        bronze_path = build_bronze_path(source_config["table"], execution_date)
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} marketing events to {output}")

        # Push to S3
        s3 = S3Destination()
        s3_uri = s3.push(str(output), source_config["table"])
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

        return len(df)

    @task
    def skip_load():
        """No upcoming events - skip loading."""
        print("No upcoming marketing events found. Skipping load.")
        return 0

    @task
    def emit_lineage():
        emit_dag09_lineage()

    @task(trigger_rule="none_failed_min_one_success")
    def summary(records: list[dict]):
        """Final summary regardless of branch taken."""
        df = pd.DataFrame(records)
        today = datetime.now().date()
        df["end_date"] = pd.to_datetime(df["end_date"])

        active = (df["end_date"].dt.date >= today).sum()
        expired = (df["end_date"].dt.date < today).sum()

        print(f"Marketing Events Summary:")
        print(f"  Total events: {len(df)}")
        print(f"  Active/upcoming: {active}")
        print(f"  Expired: {expired}")

    # Task flow with branching
    raw = extract()
    branch = check_upcoming_events(raw)
    loaded = enrich_and_load(raw)
    skipped = skip_load()
    branch >> [loaded, skipped]
    s = summary(raw)
    s >> emit_lineage()


dag_09_marketing_events()
