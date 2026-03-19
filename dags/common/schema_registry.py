"""
Schema Registry — drift detection and schema evolution for Bronze layer.

Detects new columns, missing columns, and column order changes.
Never fails the pipeline — logs warnings and adds metadata columns.
Tracks schema history in bronze/{table}/_schema.json.

Usage in DAGs:
    from common.schema_registry import detect_and_handle_drift

    df = pd.DataFrame(records)
    df = detect_and_handle_drift(df, "orders_incremental")
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Schema file path (follows _watermark_path / _offset_path pattern)
# ---------------------------------------------------------------------------
def _schema_path(table_name: str) -> Path:
    from common.bronze_utils import get_config, resolve_path
    config = get_config()
    bronze_root = resolve_path(config["bronze_root"])
    return bronze_root / table_name / "_schema.json"


def read_schema(table_name: str) -> dict | None:
    """Read schema baseline for a table. Returns None if first run."""
    path = _schema_path(table_name)
    if not path.exists():
        return None
    with open(path) as f:
        return json.load(f)


def write_schema(table_name: str, schema_data: dict) -> None:
    """Persist schema data to JSON file."""
    path = _schema_path(table_name)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(schema_data, f, indent=2)
    logger.info(f"Schema for {table_name} saved (version {schema_data['current_version']})")


# ---------------------------------------------------------------------------
# Schema extraction from DataFrame
# ---------------------------------------------------------------------------
def _extract_schema_from_df(df: pd.DataFrame) -> tuple[dict[str, str], list[str]]:
    """
    Extract column names, dtypes, and order from DataFrame.
    Excludes _-prefixed metadata columns (added by pipeline, not from source).

    Returns:
        (columns_dict, column_order_list)
    """
    source_cols = [col for col in df.columns if not col.startswith("_")]
    columns = {col: str(df[col].dtype) for col in source_cols}
    return columns, source_cols


# ---------------------------------------------------------------------------
# Core: detect and handle drift
# ---------------------------------------------------------------------------
def detect_and_handle_drift(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    """
    Compare incoming DataFrame schema against stored baseline.
    Handles drift without failing:
        - New columns: accepted, logged, recorded in metadata
        - Missing columns: filled with None, logged, recorded in metadata
        - Column order changes: reordered to baseline, logged, recorded in metadata
        - No drift: metadata columns added with drift=False

    Returns DataFrame with 5 schema metadata columns added.
    """
    if df.empty:
        df["_schema_drift_detected"] = pd.Series(dtype="bool")
        df["_schema_version"] = pd.Series(dtype="int64")
        df["_new_columns"] = pd.Series(dtype="object")
        df["_missing_columns"] = pd.Series(dtype="object")
        df["_column_order_changed"] = pd.Series(dtype="bool")
        return df

    incoming_columns, incoming_order = _extract_schema_from_df(df)
    existing = read_schema(table_name)
    now = datetime.now(timezone.utc).isoformat()

    # --- First run: create baseline ---
    if existing is None:
        schema_data = {
            "table_name": table_name,
            "current_version": 1,
            "baseline": {
                "columns": incoming_columns,
                "column_order": incoming_order,
            },
            "history": [
                {
                    "version": 1,
                    "timestamp": now,
                    "event": "initial_baseline",
                    "columns": incoming_columns,
                    "column_order": incoming_order,
                }
            ],
            "updated_at": now,
        }
        write_schema(table_name, schema_data)
        logger.info(f"[{table_name}] Initial schema baseline created with {len(incoming_columns)} columns")

        df["_schema_drift_detected"] = False
        df["_schema_version"] = 1
        df["_new_columns"] = ""
        df["_missing_columns"] = ""
        df["_column_order_changed"] = False
        return df

    # --- Compare against baseline ---
    baseline_columns = set(existing["baseline"]["columns"].keys())
    baseline_order = existing["baseline"].get("column_order", sorted(baseline_columns))
    incoming_set = set(incoming_columns.keys())

    new_cols = sorted(incoming_set - baseline_columns)
    missing_cols = sorted(baseline_columns - incoming_set)
    order_changed = _check_order_changed(incoming_order, baseline_order, new_cols, missing_cols)

    drift_detected = bool(new_cols or missing_cols or order_changed)

    if drift_detected:
        version = existing["current_version"] + 1

        # Log warnings
        if new_cols:
            logger.warning(
                f"[{table_name}] SCHEMA DRIFT: {len(new_cols)} new column(s) detected: {new_cols}"
            )
        if missing_cols:
            logger.warning(
                f"[{table_name}] SCHEMA DRIFT: {len(missing_cols)} column(s) missing: {missing_cols}. "
                f"Filling with nulls."
            )
        if order_changed:
            logger.warning(
                f"[{table_name}] SCHEMA DRIFT: Column order changed. "
                f"Reordering to match baseline."
            )

        # Handle missing columns: add them filled with None
        for col in missing_cols:
            df[col] = None

        # Reorder DataFrame to match baseline + new columns at end
        updated_order = [c for c in baseline_order if c in df.columns] + new_cols
        # Include any _-prefixed columns that were already on the df
        meta_cols = [c for c in df.columns if c.startswith("_")]
        final_order = updated_order + [c for c in meta_cols if c not in updated_order]
        df = df[[c for c in final_order if c in df.columns]]

        # Evolve baseline: add new columns, keep missing ones, update order
        evolved_columns = dict(existing["baseline"]["columns"])
        for col in new_cols:
            evolved_columns[col] = incoming_columns[col]

        evolved_order = list(baseline_order) + new_cols

        # Update schema file
        history_entry = {
            "version": version,
            "timestamp": now,
            "event": "drift_detected",
            "new_columns": new_cols,
            "removed_columns": missing_cols,
            "column_order_changed": order_changed,
            "columns": evolved_columns,
            "column_order": evolved_order,
        }
        existing["current_version"] = version
        existing["baseline"]["columns"] = evolved_columns
        existing["baseline"]["column_order"] = evolved_order
        existing["history"].append(history_entry)
        existing["updated_at"] = now
        write_schema(table_name, existing)

        logger.info(
            f"[{table_name}] Schema evolved to version {version} "
            f"(+{len(new_cols)} new, -{len(missing_cols)} missing, "
            f"order_changed={order_changed})"
        )
    else:
        version = existing["current_version"]

    # Add metadata columns
    df["_schema_drift_detected"] = drift_detected
    df["_schema_version"] = version
    df["_new_columns"] = ",".join(new_cols) if new_cols else ""
    df["_missing_columns"] = ",".join(missing_cols) if missing_cols else ""
    df["_column_order_changed"] = order_changed if drift_detected else False

    return df


def _check_order_changed(
    incoming_order: list[str],
    baseline_order: list[str],
    new_cols: list[str],
    missing_cols: list[str],
) -> bool:
    """
    Check if column order changed (ignoring new/missing columns).
    Only compares columns that exist in both baseline and incoming.
    """
    common_baseline = [c for c in baseline_order if c not in missing_cols]
    common_incoming = [c for c in incoming_order if c not in new_cols]
    return common_baseline != common_incoming
