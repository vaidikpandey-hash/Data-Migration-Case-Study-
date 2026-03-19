"""
DAG 07: Brand Campaigns from Excel
Pattern: Excel file ingestion with business logic enrichment
Source: source/excel/brand_campaigns.xlsx (sheet: active_campaigns)
Schedule: Monthly (1st of month, 6 AM)

Ingestion pattern:
    Read active campaigns from Excel spreadsheet.
    Enrich with _is_active flag and _days_remaining calculation.
    Validates date ranges (start_date <= end_date).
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
from common.quality_checks import (
    check_date_order,
    check_no_null_keys,
    check_not_empty,
)
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import CAMPAIGNS_SOURCE, CAMPAIGNS_BRONZE, CAMPAIGNS_S3
from common.ol_extractors import emit_dag07_lineage


@dag(
    schedule="0 6 1 * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "excel", "campaigns"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_07_brand_campaign_api():

    @task(inlets=[CAMPAIGNS_SOURCE])
    def extract():
        """Read active campaigns from Excel."""
        config = get_config()
        source_config = config["sources"]["brand_campaigns"]
        excel_path = resolve_path(source_config["excel_path"])
        sheet = source_config["sheet_name"]

        df = pd.read_excel(excel_path, sheet_name=sheet)
        print(f"Extracted {len(df)} campaigns from {excel_path} (sheet: {sheet})")
        return df.to_dict(orient="records")

    @task
    def validate(records: list[dict]):
        """Validate campaign data."""
        df = pd.DataFrame(records)
        check_not_empty(df, "brand_campaigns")
        check_no_null_keys(df, ["campaign_id", "brand_name"])
        check_date_order(df, "start_date", "end_date", "campaigns")
        return records

    @task(outlets=[CAMPAIGNS_BRONZE])
    def enrich_and_load(records: list[dict], **context):
        """Add activity flags, days remaining, write to bronze."""
        config = get_config()
        source_config = config["sources"]["brand_campaigns"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Business logic enrichment
        today = datetime.now().date()
        df["start_date"] = pd.to_datetime(df["start_date"])
        df["end_date"] = pd.to_datetime(df["end_date"])

        df["_is_active"] = (
            (df["start_date"].dt.date <= today) & (df["end_date"].dt.date >= today)
        )
        df["_days_remaining"] = (df["end_date"].dt.date - today).apply(
            lambda d: max(d.days, 0) if hasattr(d, "days") else 0
        )

        active_count = df["_is_active"].sum()
        print(f"{active_count} campaigns currently active, "
              f"{len(df) - active_count} upcoming/expired")

        # Standard metadata
        batch_id = generate_batch_id("dag_07_brand_campaign_api", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="brand_campaigns.xlsx",
        )

        # Write to bronze
        bronze_path = build_bronze_path(source_config["table"], execution_date)
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} campaigns to {output}")
        return str(output)

    @task(inlets=[CAMPAIGNS_BRONZE], outlets=[CAMPAIGNS_S3])
    def push_to_s3(bronze_path: str):
        """Upload campaign data to S3."""
        if bronze_path is None:
            return
        s3 = S3Destination()
        s3_uri = s3.push(bronze_path, "brand_campaign_api")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def emit_lineage():
        emit_dag07_lineage()

    # Task flow
    raw = extract()
    validated = validate(raw)
    result = enrich_and_load(validated)
    s3 = push_to_s3(result)
    s3 >> emit_lineage()


dag_07_brand_campaign_api()
