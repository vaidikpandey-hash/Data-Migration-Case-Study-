"""
DAG 03: Order Status CDC (Change Data Capture)
Pattern: JSONL change log consumption with offset tracking
Source: source/cdc_log/order_changes.jsonl
Schedule: Every 3 hours

Ingestion pattern:
    Read new lines from order_changes.jsonl since last offset.
    Each line is a Debezium-style CDC event with op column (I/U/D).
    Raw events stored as-is in bronze - no merge (that's Silver's job).
    _cdc_sequence_no added for downstream ordering.
"""

import json
from datetime import timedelta

import pandas as pd
import pendulum
from airflow.sdk import dag, task

from common.bronze_utils import (
    build_bronze_path,
    enrich_metadata,
    generate_batch_id,
    get_config,
    read_offset,
    resolve_path,
    write_bronze_parquet,
    write_offset,
)
from destination.s3_destination import S3Destination
from common.quality_checks import check_not_empty, check_no_null_keys, check_valid_values
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import ORDER_STATUS_CDC_SOURCE, ORDER_STATUS_CDC_BRONZE, ORDER_STATUS_CDC_S3
from common.ol_extractors import emit_dag03_lineage


@dag(
    schedule="0 */3 * * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "cdc", "jsonl"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    doc_md=__doc__,
)
def dag_03_order_status_cdc():

    @task(inlets=[ORDER_STATUS_CDC_SOURCE])
    def extract(**context):
        """Read new CDC events from JSONL file since last offset."""
        config = get_config()
        source_config = config["sources"]["order_status"]
        cdc_path = resolve_path(source_config["cdc_path"])
        table = source_config["table"]

        last_offset = read_offset(table)
        print(f"Reading from offset {last_offset}")

        events = []
        with open(cdc_path) as f:
            for i, line in enumerate(f):
                if i < last_offset:
                    continue
                line = line.strip()
                if line:
                    events.append(json.loads(line))

        new_offset = last_offset + len(events)
        print(f"Read {len(events)} new CDC events (offset {last_offset} -> {new_offset})")
        return {"events": events, "new_offset": new_offset}

    @task
    def validate(extract_result: dict):
        """Validate CDC events."""
        events = extract_result["events"]
        if not events:
            print("No new CDC events")
            return extract_result

        df = pd.DataFrame(events)
        check_not_empty(df, "order_status_cdc")
        check_no_null_keys(df, ["change_id", "order_id"])
        check_valid_values(df, "op", {"I", "U", "D"}, "cdc_op_type")
        return extract_result

    @task(outlets=[ORDER_STATUS_CDC_BRONZE])
    def enrich_and_load(extract_result: dict, **context):
        """Add CDC sequence numbers, metadata, write to bronze."""
        events = extract_result["events"]
        if not events:
            print("No events to load")
            return {"new_offset": extract_result["new_offset"], "bronze_path": None}

        config = get_config()
        source_config = config["sources"]["order_status"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(events)
        df = detect_and_handle_drift(df, source_config["table"])

        # CDC enrichment: sequence number for ordering
        df["_cdc_sequence_no"] = range(1, len(df) + 1)
        df["_event_type"] = df["op"].map({"I": "INSERT", "U": "UPDATE", "D": "DELETE"})

        # Standard metadata
        batch_id = generate_batch_id("dag_03_order_status_cdc", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="order_changes.jsonl",
        )

        # Write to bronze (hourly partition for frequent CDC)
        bronze_path = build_bronze_path(source_config["table"], execution_date, "hourly")
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} CDC events to {output}")
        return {"new_offset": extract_result["new_offset"], "bronze_path": str(output)}

    @task(inlets=[ORDER_STATUS_CDC_BRONZE], outlets=[ORDER_STATUS_CDC_S3])
    def push_to_s3(load_result: dict):
        """Upload CDC bronze parquet to S3."""
        if load_result["bronze_path"] is None:
            print("No data to push to S3")
            return
        s3 = S3Destination()
        s3_uri = s3.push(load_result["bronze_path"], "order_status_cdc")
        if s3_uri:
            print(f"Pushed CDC to S3: {s3_uri}")

    @task
    def update_cdc_offset(load_result: dict):
        """Update offset tracker after successful load."""
        config = get_config()
        table = config["sources"]["order_status"]["table"]
        write_offset(table, load_result["new_offset"])
        print(f"CDC offset updated to {load_result['new_offset']}")

    @task
    def emit_lineage():
        emit_dag03_lineage()

    # Task flow
    raw = extract()
    validated = validate(raw)
    load_result = enrich_and_load(validated)
    s3 = push_to_s3(load_result)
    update_cdc_offset(load_result)
    s3 >> emit_lineage()


dag_03_order_status_cdc()
