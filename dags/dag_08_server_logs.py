"""
DAG 08: Server Log Parsing
Pattern: Raw text log file -> structured Parquet
Source: source/logs/server_access.log (Apache Combined Log Format)
Schedule: Every 15 minutes (Kafka consumes continuously, DAG pulls micro-batch)

Ingestion pattern:
    Read new lines from server_access.log since last offset.
    Parse Apache-style log lines with regex into structured columns.
    Enrich with _log_level, _is_error, _endpoint_category.
"""

import re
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
from common.quality_checks import check_not_empty
from common.schema_registry import detect_and_handle_drift
from destination.s3_destination import S3Destination
from common.lineage_datasets import SERVER_LOGS_SOURCE, SERVER_LOGS_BRONZE, SERVER_LOGS_S3
from common.ol_extractors import emit_dag08_lineage

# Apache Combined Log Format regex
# Example: 10.168.45.12 - user_1023 [15/Jan/2024:10:23:45 +0530] "POST /api/v1/place_order HTTP/1.1" 201 342 "https://swish.app/cart" "SwishApp/3.2.1 Android/13" 245
LOG_PATTERN = re.compile(
    r'(?P<ip>[\d.]+)\s+'
    r'-\s+'
    r'(?P<user>\S+)\s+'
    r'\[(?P<timestamp>[^\]]+)\]\s+'
    r'"(?P<method>\S+)\s+(?P<endpoint>\S+)\s+\S+"\s+'
    r'(?P<status_code>\d+)\s+'
    r'(?P<response_bytes>\d+)\s+'
    r'"(?P<referrer>[^"]*)"\s+'
    r'"(?P<user_agent>[^"]*)"\s*'
    r'(?P<latency_ms>\d+)?'
)

# Endpoint category mapping
ENDPOINT_CATEGORIES = {
    "/api/v1/place_order": "order",
    "/api/v1/payment": "payment",
    "/api/v1/track_order": "tracking",
    "/api/v1/rate_order": "feedback",
    "/api/v1/search_restaurants": "search",
    "/api/v1/menu": "menu",
    "/health": "health",
    "/api/v1/user/profile": "user",
    "/api/v1/cart/add": "cart",
    "/api/v1/cart/remove": "cart",
}


def _classify_log_level(status_code: int) -> str:
    if status_code < 300:
        return "INFO"
    elif status_code < 400:
        return "WARN"
    elif status_code < 500:
        return "WARN"
    else:
        return "ERROR"


def _classify_endpoint(endpoint: str) -> str:
    return ENDPOINT_CATEGORIES.get(endpoint, "other")


@dag(
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "logs", "parsing"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_08_server_logs():

    @task(inlets=[SERVER_LOGS_SOURCE])
    def extract(**context):
        """Read new log lines since last offset."""
        config = get_config()
        source_config = config["sources"]["server_logs"]
        log_path = resolve_path(source_config["log_path"])
        table = source_config["table"]

        last_offset = read_offset(table)
        print(f"Reading from line offset {last_offset}")

        lines = []
        with open(log_path) as f:
            for i, line in enumerate(f):
                if i < last_offset:
                    continue
                line = line.strip()
                if line:
                    lines.append(line)

        new_offset = last_offset + len(lines)
        print(f"Read {len(lines)} new log lines (offset {last_offset} -> {new_offset})")
        return {"lines": lines, "new_offset": new_offset}

    @task
    def parse_logs(extract_result: dict):
        """Parse raw log lines into structured records."""
        lines = extract_result["lines"]
        if not lines:
            return {"records": [], "new_offset": extract_result["new_offset"]}

        records = []
        parse_errors = 0
        for line in lines:
            match = LOG_PATTERN.match(line)
            if match:
                d = match.groupdict()
                d["status_code"] = int(d["status_code"])
                d["response_bytes"] = int(d["response_bytes"])
                d["latency_ms"] = int(d["latency_ms"]) if d.get("latency_ms") else 0
                records.append(d)
            else:
                parse_errors += 1

        if parse_errors > 0:
            print(f"WARNING: {parse_errors} lines could not be parsed")
        print(f"Parsed {len(records)} log entries successfully")
        return {"records": records, "new_offset": extract_result["new_offset"]}

    @task
    def validate(parse_result: dict):
        """Validate parsed log data."""
        records = parse_result["records"]
        if not records:
            return parse_result

        df = pd.DataFrame(records)
        check_not_empty(df, "server_logs")
        return parse_result

    @task(outlets=[SERVER_LOGS_BRONZE])
    def enrich_and_load(parse_result: dict, **context):
        """Classify logs, add metadata, write to bronze."""
        records = parse_result["records"]
        if not records:
            print("No logs to load")
            return {"new_offset": parse_result["new_offset"], "bronze_path": None}

        config = get_config()
        source_config = config["sources"]["server_logs"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Log enrichment
        df["_log_level"] = df["status_code"].apply(_classify_log_level)
        df["_is_error"] = df["status_code"] >= 500
        df["_endpoint_category"] = df["endpoint"].apply(_classify_endpoint)

        error_count = df["_is_error"].sum()
        print(f"Log summary: {len(df)} entries, {error_count} errors, "
              f"categories: {df['_endpoint_category'].value_counts().to_dict()}")

        # Standard metadata
        batch_id = generate_batch_id("dag_08_server_logs", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="server_access.log",
        )

        # Write to bronze
        bronze_path = build_bronze_path(source_config["table"], execution_date)
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} log entries to {output}")
        return {"new_offset": parse_result["new_offset"], "bronze_path": str(output)}

    @task(inlets=[SERVER_LOGS_BRONZE], outlets=[SERVER_LOGS_S3])
    def push_to_s3(load_result: dict):
        """Upload server logs to S3."""
        if not load_result.get("bronze_path"):
            return
        s3 = S3Destination()
        s3_uri = s3.push(load_result["bronze_path"], "server_logs")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def update_log_offset(load_result: dict):
        """Update line offset after successful processing."""
        config = get_config()
        table = config["sources"]["server_logs"]["table"]
        write_offset(table, load_result["new_offset"])
        print(f"Log offset updated to {load_result['new_offset']}")

    @task
    def emit_lineage():
        emit_dag08_lineage()

    # Task flow
    raw = extract()
    parsed = parse_logs(raw)
    validated = validate(parsed)
    load_result = enrich_and_load(validated)
    s3 = push_to_s3(load_result)
    update_log_offset(load_result)
    s3 >> emit_lineage()


dag_08_server_logs()
