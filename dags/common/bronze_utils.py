"""
Bronze layer utilities for Swish Food Delivery.
Shared functions used by all DAGs: config loading, path building,
metadata enrichment, Parquet writing, and watermark management.
"""

import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Project paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

_config_cache: dict | None = None


def get_project_root() -> Path:
    return PROJECT_ROOT


def get_config() -> dict:
    """Load bronze_config.yaml. Caches after first call."""
    global _config_cache
    if _config_cache is None:
        config_path = PROJECT_ROOT / "config" / "bronze_config.yaml"
        with open(config_path) as f:
            _config_cache = yaml.safe_load(f)
    return _config_cache


def resolve_path(relative_path: str) -> Path:
    """Resolve a config-relative path to an absolute path."""
    return PROJECT_ROOT / relative_path


# ---------------------------------------------------------------------------
# Path building
# ---------------------------------------------------------------------------
def build_bronze_path(
    table_name: str,
    execution_date: datetime,
    partition_style: str = "daily",
) -> Path:
    """
    Build Hive-style partitioned path for bronze data.

    partition_style options:
        - "daily":   bronze/{table}/year=YYYY/month=MM/day=DD/
        - "hourly":  bronze/{table}/year=YYYY/month=MM/day=DD/hour=HH/
        - "minute":  bronze/{table}/year=YYYY/month=MM/day=DD/hour=HH/minute_bucket=MM/
        - "snapshot": bronze/{table}/snapshot=YYYY-MM-DD/
    """
    config = get_config()
    bronze_root = resolve_path(config["bronze_root"])

    if partition_style == "snapshot":
        return bronze_root / table_name / f"snapshot={execution_date.strftime('%Y-%m-%d')}"

    parts = [
        bronze_root / table_name,
        Path(f"year={execution_date.year}"),
        Path(f"month={execution_date.month:02d}"),
        Path(f"day={execution_date.day:02d}"),
    ]
    if partition_style in ("hourly", "minute"):
        parts.append(Path(f"hour={execution_date.hour:02d}"))
    if partition_style == "minute":
        bucket = (execution_date.minute // 5) * 5
        parts.append(Path(f"minute_bucket={bucket:02d}"))

    result = parts[0]
    for p in parts[1:]:
        result = result / p
    return result


# ---------------------------------------------------------------------------
# Batch ID
# ---------------------------------------------------------------------------
def generate_batch_id(dag_id: str, execution_date: datetime) -> str:
    """Deterministic batch ID from dag_id + execution_date."""
    return f"{dag_id}_{execution_date.strftime('%Y%m%d_%H%M%S')}"


# ---------------------------------------------------------------------------
# Metadata enrichment
# ---------------------------------------------------------------------------
def enrich_metadata(
    df: pd.DataFrame,
    source_system: str,
    batch_id: str,
    file_name: str = "",
) -> pd.DataFrame:
    """Add standard bronze metadata columns to a DataFrame."""
    df = df.copy()
    df["_ingestion_time"] = datetime.now(timezone.utc).isoformat()
    df["_source_system"] = source_system
    df["_batch_id"] = batch_id
    df["_file_name"] = file_name
    return df


def compute_record_hash(df: pd.DataFrame, columns: list[str] | None = None) -> pd.Series:
    """
    Compute SHA256 hash for each row.
    If columns is None, uses all non-metadata columns.
    """
    if columns is None:
        columns = [c for c in df.columns if not c.startswith("_")]
    return df[columns].astype(str).apply(
        lambda row: hashlib.sha256("|".join(row).encode()).hexdigest(),
        axis=1,
    )


# ---------------------------------------------------------------------------
# Parquet writing
# ---------------------------------------------------------------------------
def write_bronze_parquet(df: pd.DataFrame, path: Path, filename: str | None = None) -> Path:
    """
    Write DataFrame as snappy-compressed Parquet.
    Creates parent dirs automatically. Returns the written file path.
    """
    path = Path(path)
    path.mkdir(parents=True, exist_ok=True)

    if filename is None:
        filename = "data.parquet"
    file_path = path / filename

    table = pa.Table.from_pandas(df)
    pq.write_table(table, str(file_path), compression="snappy")

    logger.info(f"Wrote {len(df)} rows to {file_path}")
    return file_path


# ---------------------------------------------------------------------------
# Watermark management
# ---------------------------------------------------------------------------
def _watermark_path(table_name: str) -> Path:
    config = get_config()
    bronze_root = resolve_path(config["bronze_root"])
    return bronze_root / table_name / "_watermark.json"


def read_watermark(table_name: str) -> str | None:
    """
    Read the last high-watermark value for a table.
    Returns None if no previous watermark exists.
    """
    wm_path = _watermark_path(table_name)
    if not wm_path.exists():
        return None
    with open(wm_path) as f:
        data = json.load(f)
    return data.get("watermark_value")


def write_watermark(table_name: str, value: str) -> None:
    """Persist the new watermark after a successful load."""
    wm_path = _watermark_path(table_name)
    wm_path.parent.mkdir(parents=True, exist_ok=True)
    with open(wm_path, "w") as f:
        json.dump({
            "table_name": table_name,
            "watermark_value": value,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }, f, indent=2)
    logger.info(f"Watermark for {table_name} updated to {value}")


# ---------------------------------------------------------------------------
# Offset management (for line-based sources like logs, CDC)
# ---------------------------------------------------------------------------
def _offset_path(table_name: str) -> Path:
    config = get_config()
    bronze_root = resolve_path(config["bronze_root"])
    return bronze_root / table_name / "_offset.json"


def read_offset(table_name: str) -> int:
    """Read last processed line offset. Returns 0 if no previous offset."""
    off_path = _offset_path(table_name)
    if not off_path.exists():
        return 0
    with open(off_path) as f:
        data = json.load(f)
    return data.get("offset", 0)


def write_offset(table_name: str, offset: int) -> None:
    """Persist the new line offset after successful processing."""
    off_path = _offset_path(table_name)
    off_path.parent.mkdir(parents=True, exist_ok=True)
    with open(off_path, "w") as f:
        json.dump({
            "table_name": table_name,
            "offset": offset,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }, f, indent=2)
    logger.info(f"Offset for {table_name} updated to {offset}")


# ---------------------------------------------------------------------------
# Processed files tracking (for streaming/batch file sources)
# ---------------------------------------------------------------------------
def _processed_files_path(table_name: str) -> Path:
    config = get_config()
    bronze_root = resolve_path(config["bronze_root"])
    return bronze_root / table_name / "_processed_files.json"


def read_processed_files(table_name: str) -> set[str]:
    """Get set of already-processed filenames."""
    pf_path = _processed_files_path(table_name)
    if not pf_path.exists():
        return set()
    with open(pf_path) as f:
        data = json.load(f)
    return set(data.get("files", []))


def write_processed_files(table_name: str, files: set[str]) -> None:
    """Update the set of processed filenames."""
    pf_path = _processed_files_path(table_name)
    pf_path.parent.mkdir(parents=True, exist_ok=True)
    with open(pf_path, "w") as f:
        json.dump({
            "table_name": table_name,
            "files": sorted(files),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }, f, indent=2)
