
import logging

import pandas as pd
from airflow.exceptions import AirflowFailException

logger = logging.getLogger(__name__)


def check_not_empty(df: pd.DataFrame, context: str = "") -> None:
    """Fail the task if DataFrame is empty."""
    if df.empty:
        raise AirflowFailException(f"DataFrame is empty. Context: {context}")
    logger.info(f"[{context}] Row count: {len(df)}")


def check_no_null_keys(df: pd.DataFrame, key_columns: list[str]) -> None:
    """Fail if any key column has null values."""
    for col in key_columns:
        if col not in df.columns:
            raise AirflowFailException(f"Key column '{col}' not found in DataFrame")
        null_count = df[col].isnull().sum()
        if null_count > 0:
            raise AirflowFailException(
                f"Key column '{col}' has {null_count} null values"
            )
    logger.info(f"Key columns {key_columns} have no nulls")


def check_row_count_range(
    df: pd.DataFrame,
    min_rows: int,
    max_rows: int,
    context: str = "",
) -> None:
    """Warn if outside expected range; fail if zero rows."""
    count = len(df)
    if count == 0:
        raise AirflowFailException(f"Zero rows. Context: {context}")
    if count < min_rows:
        logger.warning(f"[{context}] Row count {count} below minimum {min_rows}")
    if count > max_rows:
        logger.warning(f"[{context}] Row count {count} above maximum {max_rows}")
    logger.info(f"[{context}] Row count {count} (expected {min_rows}-{max_rows})")


def check_schema_match(
    df: pd.DataFrame,
    expected_columns: list[str],
    context: str = "",
    fail_on_missing: bool = False,
) -> None:
    """Check for missing/extra columns. Warns by default, fails only if fail_on_missing=True."""
    missing = set(expected_columns) - set(df.columns)
    extra = set(df.columns) - set(expected_columns) - {c for c in df.columns if c.startswith("_")}

    if missing:
        msg = f"[{context}] Missing columns: {missing}. Found: {list(df.columns)}"
        if fail_on_missing:
            raise AirflowFailException(msg)
        else:
            logger.warning(msg)

    if extra:
        logger.info(f"[{context}] Extra columns detected (schema drift): {extra}")

    logger.info(
        f"[{context}] Schema check done. Expected {len(expected_columns)}, "
        f"found {len(df.columns)} (missing={len(missing)}, extra={len(extra)})"
    )


def check_valid_values(
    df: pd.DataFrame,
    column: str,
    valid_values: set,
    context: str = "",
) -> None:
    """Fail if column contains values outside the valid set."""
    invalid = set(df[column].dropna().unique()) - valid_values
    if invalid:
        raise AirflowFailException(
            f"[{context}] Column '{column}' has invalid values: {invalid}"
        )
    logger.info(f"[{context}] Column '{column}' values are all valid")


def check_date_order(
    df: pd.DataFrame,
    start_col: str,
    end_col: str,
    context: str = "",
) -> None:
    """Warn if any rows have start_date > end_date."""
    if start_col not in df.columns or end_col not in df.columns:
        return
    start = pd.to_datetime(df[start_col], errors="coerce")
    end = pd.to_datetime(df[end_col], errors="coerce")
    violations = (start > end).sum()
    if violations > 0:
        logger.warning(
            f"[{context}] {violations} rows have {start_col} > {end_col}"
        )
    else:
        logger.info(f"[{context}] Date order check passed ({start_col} <= {end_col})")
