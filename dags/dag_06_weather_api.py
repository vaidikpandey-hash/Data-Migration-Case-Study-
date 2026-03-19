"""
DAG 06: Weather API Ingestion
Pattern: Live HTTP API call to OpenWeatherMap
Source: OpenWeatherMap API (with cached fallback)
Schedule: Weekly (Sunday 2 AM)

Ingestion pattern:
    Call weather API for 8 Indian cities.
    Parse nested JSON response into flat DataFrame.
    Enrich with API health metrics (_api_response_code, _api_latency_ms).
    Falls back to cached sample if no API key is configured.
"""

import json
import os
import time
from datetime import timedelta

import pandas as pd
import pendulum
import requests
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
from common.quality_checks import check_no_null_keys, check_not_empty
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import WEATHER_API_SOURCE, WEATHER_BRONZE, WEATHER_S3
from common.ol_extractors import emit_dag06_lineage


@dag(
    schedule="0 2 * * 0",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "api", "weather"],
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    doc_md=__doc__,
)
def dag_06_weather_api():

    @task(inlets=[WEATHER_API_SOURCE])
    def fetch_weather():
        """Fetch weather data from API or cached fallback."""
        config = get_config()
        source_config = config["sources"]["weather"]

        api_key = os.environ.get(source_config.get("api_key_env_var", ""), "")
        cities = source_config["cities"]
        records = []

        if api_key:
            # Live API mode
            print(f"Using live OpenWeatherMap API for {len(cities)} cities")
            base_url = source_config["api_base_url"]

            for city_info in cities:
                start_time = time.time()
                try:
                    resp = requests.get(
                        base_url,
                        params={
                            "lat": city_info["lat"],
                            "lon": city_info["lon"],
                            "appid": api_key,
                            "units": "metric",
                        },
                        timeout=10,
                    )
                    latency_ms = round((time.time() - start_time) * 1000, 1)
                    status_code = resp.status_code

                    if resp.status_code == 200:
                        data = resp.json()
                        records.append({
                            "city": city_info["name"],
                            "latitude": city_info["lat"],
                            "longitude": city_info["lon"],
                            "temperature_c": data["main"]["temp"],
                            "feels_like_c": data["main"]["feels_like"],
                            "humidity_pct": data["main"]["humidity"],
                            "wind_speed_kmh": round(data["wind"]["speed"] * 3.6, 1),
                            "rain_probability": data.get("rain", {}).get("1h", 0),
                            "weather_condition": data["weather"][0]["main"],
                            "weather_description": data["weather"][0]["description"],
                            "recorded_at": pd.Timestamp.now().isoformat(),
                            "_api_response_code": status_code,
                            "_api_latency_ms": latency_ms,
                        })
                    else:
                        print(f"API error for {city_info['name']}: {resp.status_code}")
                        records.append({
                            "city": city_info["name"],
                            "latitude": city_info["lat"],
                            "longitude": city_info["lon"],
                            "_api_response_code": status_code,
                            "_api_latency_ms": latency_ms,
                        })
                except requests.RequestException as e:
                    latency_ms = round((time.time() - start_time) * 1000, 1)
                    print(f"Request failed for {city_info['name']}: {e}")
                    records.append({
                        "city": city_info["name"],
                        "_api_response_code": 0,
                        "_api_latency_ms": latency_ms,
                    })
        else:
            # Fallback: use cached sample
            print("No API key found. Using cached weather sample.")
            cache_path = resolve_path(source_config["cache_path"])
            with open(cache_path) as f:
                cached = json.load(f)

            for entry in cached["data"]:
                entry["_api_response_code"] = 200
                entry["_api_latency_ms"] = 0.0
                records.append(entry)

        print(f"Fetched weather data for {len(records)} cities")
        return records

    @task
    def validate(records: list[dict]):
        """Validate weather data."""
        df = pd.DataFrame(records)
        check_not_empty(df, "weather_api")
        check_no_null_keys(df, ["city"])
        return records

    @task(outlets=[WEATHER_BRONZE])
    def enrich_and_load(records: list[dict], **context):
        """Add metadata and write to bronze."""
        config = get_config()
        source_config = config["sources"]["weather"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Standard metadata
        batch_id = generate_batch_id("dag_06_weather_api", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="weather_api_response",
        )

        # Hourly partitioning for weather data
        bronze_path = build_bronze_path(source_config["table"], execution_date, "hourly")
        filename = f"{batch_id}.parquet"
        output = write_bronze_parquet(df, bronze_path, filename)
        print(f"Loaded {len(df)} weather records to {output}")
        return str(output)

    @task(inlets=[WEATHER_BRONZE], outlets=[WEATHER_S3])
    def push_to_s3(bronze_path: str):
        """Upload weather data to S3."""
        if bronze_path is None:
            return
        s3 = S3Destination()
        s3_uri = s3.push(bronze_path, "weather_api")
        if s3_uri:
            print(f"Pushed to S3: {s3_uri}")

    @task
    def emit_lineage():
        emit_dag06_lineage()

    # Task flow
    raw = fetch_weather()
    validated = validate(raw)
    result = enrich_and_load(validated)
    s3 = push_to_s3(result)
    s3 >> emit_lineage()


dag_06_weather_api()
