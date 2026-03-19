"""Tests for bronze layer utilities."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

# Add dags to path so we can import common modules
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from common.bronze_utils import (
    build_bronze_path,
    compute_record_hash,
    enrich_metadata,
    generate_batch_id,
    read_watermark,
    write_bronze_parquet,
    write_watermark,
)


class TestBuildBronzePath:
    def test_daily_partition(self):
        dt = datetime(2024, 3, 15, 10, 30)
        path = build_bronze_path("test_table", dt, "daily")
        assert "test_table" in str(path)
        assert "year=2024" in str(path)
        assert "month=03" in str(path)
        assert "day=15" in str(path)
        assert "hour=" not in str(path)

    def test_hourly_partition(self):
        dt = datetime(2024, 3, 15, 10, 30)
        path = build_bronze_path("test_table", dt, "hourly")
        assert "hour=10" in str(path)

    def test_minute_partition(self):
        dt = datetime(2024, 3, 15, 10, 37)
        path = build_bronze_path("test_table", dt, "minute")
        assert "hour=10" in str(path)
        assert "minute_bucket=35" in str(path)  # 37 -> bucket 35

    def test_snapshot_partition(self):
        dt = datetime(2024, 3, 15)
        path = build_bronze_path("test_table", dt, "snapshot")
        assert "snapshot=2024-03-15" in str(path)


class TestGenerateBatchId:
    def test_deterministic(self):
        dt = datetime(2024, 1, 15, 10, 30, 0)
        id1 = generate_batch_id("my_dag", dt)
        id2 = generate_batch_id("my_dag", dt)
        assert id1 == id2

    def test_format(self):
        dt = datetime(2024, 1, 15, 10, 30, 0)
        batch_id = generate_batch_id("my_dag", dt)
        assert batch_id == "my_dag_20240115_103000"

    def test_different_dags_different_ids(self):
        dt = datetime(2024, 1, 15, 10, 30, 0)
        id1 = generate_batch_id("dag_a", dt)
        id2 = generate_batch_id("dag_b", dt)
        assert id1 != id2


class TestEnrichMetadata:
    def test_adds_four_columns(self):
        df = pd.DataFrame({"col1": [1, 2], "col2": ["a", "b"]})
        enriched = enrich_metadata(df, "test_source", "batch_123", "file.csv")
        assert "_ingestion_time" in enriched.columns
        assert "_source_system" in enriched.columns
        assert "_batch_id" in enriched.columns
        assert "_file_name" in enriched.columns

    def test_source_system_value(self):
        df = pd.DataFrame({"col1": [1]})
        enriched = enrich_metadata(df, "my_source", "batch_1")
        assert enriched["_source_system"].iloc[0] == "my_source"

    def test_does_not_modify_original(self):
        df = pd.DataFrame({"col1": [1]})
        original_cols = list(df.columns)
        enrich_metadata(df, "src", "batch")
        assert list(df.columns) == original_cols


class TestComputeRecordHash:
    def test_same_data_same_hash(self):
        df = pd.DataFrame({"a": [1], "b": ["x"]})
        h1 = compute_record_hash(df)
        h2 = compute_record_hash(df)
        assert h1.iloc[0] == h2.iloc[0]

    def test_different_data_different_hash(self):
        df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
        hashes = compute_record_hash(df)
        assert hashes.iloc[0] != hashes.iloc[1]

    def test_ignores_metadata_columns(self):
        df = pd.DataFrame({"a": [1], "_metadata": ["ignore"]})
        hashes = compute_record_hash(df)
        assert len(hashes) == 1


class TestWriteBronzeParquet:
    def test_writes_parquet(self, tmp_path):
        df = pd.DataFrame({"x": [1, 2, 3]})
        output = write_bronze_parquet(df, tmp_path)
        assert output.exists()
        assert output.suffix == ".parquet"

    def test_row_count_preserved(self, tmp_path):
        df = pd.DataFrame({"x": list(range(100))})
        output = write_bronze_parquet(df, tmp_path)
        loaded = pd.read_parquet(output)
        assert len(loaded) == 100

    def test_custom_filename(self, tmp_path):
        df = pd.DataFrame({"x": [1]})
        output = write_bronze_parquet(df, tmp_path, "custom.parquet")
        assert output.name == "custom.parquet"


class TestWatermark:
    def test_round_trip(self, tmp_path, monkeypatch):
        # Patch the watermark path to use tmp_path
        import common.bronze_utils as bu
        monkeypatch.setattr(bu, "_watermark_path",
                            lambda table: tmp_path / table / "_watermark.json")

        write_watermark("test_table", "2024-01-15T10:30:00")
        value = read_watermark("test_table")
        assert value == "2024-01-15T10:30:00"

    def test_no_watermark_returns_none(self, tmp_path, monkeypatch):
        import common.bronze_utils as bu
        monkeypatch.setattr(bu, "_watermark_path",
                            lambda table: tmp_path / "nonexistent" / "_watermark.json")

        value = read_watermark("missing_table")
        assert value is None
