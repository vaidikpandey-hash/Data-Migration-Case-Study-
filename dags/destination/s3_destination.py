"""
S3 Destination — centralized S3 upload logic with retry queue.

Usage in DAGs:
    from destination.s3_destination import S3Destination

    s3 = S3Destination()
    s3.push(local_path="/opt/airflow/bronze/orders_incremental/...", table_name="orders_incremental")

Retry queue:
    If an S3 upload fails due to S3-side errors (5xx, throttling, network),
    the failed upload is queued to a local JSON file. The retry_failed_uploads()
    method can be called to retry all queued items.
"""

import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError, ConnectionClosedError

logger = logging.getLogger(__name__)

# S3-side error codes that warrant a retry
_RETRYABLE_S3_ERRORS = {
    "InternalError",
    "ServiceUnavailable",
    "SlowDown",
    "RequestTimeout",
    "RequestTimeTooSkewed",
    "BucketNotEmpty",
}

# HTTP status codes from S3 that are retryable
_RETRYABLE_STATUS_CODES = {500, 502, 503, 504, 429}


class S3Destination:
    """Centralized S3 upload handler with retry queue for S3-side failures."""

    def __init__(self, config: dict | None = None):
        """
        Initialize with config dict or auto-load from bronze_config.yaml.

        Args:
            config: Optional config dict. If None, loads from bronze_config.yaml.
        """
        if config is None:
            from common.bronze_utils import get_config
            config = get_config()

        s3_config = config.get("s3", {})
        self._bucket = s3_config.get("bucket", "")
        self._prefix = s3_config.get("prefix", "")
        self._enabled_tables = set(s3_config.get("enabled_tables", []))
        self._bronze_root = self._resolve_path(config.get("bronze_root", "bronze"))
        self._max_retries = s3_config.get("max_retries", 3)
        self._retry_backoff = s3_config.get("retry_backoff_seconds", 5)

        self._client = None
        self._retry_queue_path = self._bronze_root / "_s3_retry_queue.json"

    def _resolve_path(self, relative: str) -> Path:
        from common.bronze_utils import get_project_root
        return get_project_root() / relative

    def _get_client(self):
        """Lazy-init S3 client."""
        if self._client is None:
            self._client = boto3.client(
                "s3",
                aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
                region_name=os.environ.get("AWS_DEFAULT_REGION", "ap-south-1"),
            )
        return self._client

    def is_enabled(self, table_name: str) -> bool:
        """Check if a table is configured for S3 upload."""
        return table_name in self._enabled_tables

    # ------------------------------------------------------------------
    # Core upload
    # ------------------------------------------------------------------
    def push(self, local_path: str | Path, table_name: str) -> str | None:
        """
        Upload a bronze file or directory to S3.

        Skips if table not in enabled_tables.
        Retries on S3-side errors, queues to retry file if all retries fail.

        Returns S3 URI on success, None if skipped or fully failed.
        """
        if not self.is_enabled(table_name):
            logger.info(f"S3 push skipped for {table_name} (not in enabled_tables)")
            return None

        local_path = Path(local_path)
        if not local_path.exists():
            logger.warning(f"Path does not exist: {local_path}")
            return None

        files_to_upload = []
        if local_path.is_file():
            files_to_upload.append(local_path)
        elif local_path.is_dir():
            files_to_upload = [f for f in local_path.rglob("*") if f.is_file()]

        if not files_to_upload:
            logger.info(f"No files to upload from {local_path}")
            return None

        uploaded = []
        failed = []

        for file_path in files_to_upload:
            s3_key = self._build_s3_key(file_path)
            success = self._upload_with_retry(file_path, s3_key)
            if success:
                uploaded.append(f"s3://{self._bucket}/{s3_key}")
            else:
                failed.append({
                    "local_path": str(file_path),
                    "s3_key": s3_key,
                    "table_name": table_name,
                    "queued_at": datetime.now(timezone.utc).isoformat(),
                })

        if failed:
            self._enqueue_failed(failed)
            logger.error(f"{len(failed)} files failed to upload and queued for retry")

        if uploaded:
            logger.info(f"Pushed {len(uploaded)} files to s3://{self._bucket}/{self._prefix}/{table_name}/")

        if len(uploaded) == 1:
            return uploaded[0]
        elif uploaded:
            return f"s3://{self._bucket}/{self._prefix}/{table_name}/ ({len(uploaded)} files)"
        return None

    def _build_s3_key(self, file_path: Path) -> str:
        """Build S3 key from local file path, mirroring bronze directory structure."""
        try:
            relative = file_path.relative_to(self._bronze_root)
        except ValueError:
            # File is outside bronze root, use filename only
            relative = Path(file_path.name)
        return f"{self._prefix}/{relative.as_posix()}"

    def _upload_with_retry(self, file_path: Path, s3_key: str) -> bool:
        """
        Upload a single file with exponential backoff retry.
        Only retries on S3-side errors (5xx, throttling, connection issues).
        """
        client = self._get_client()

        for attempt in range(1, self._max_retries + 1):
            try:
                client.upload_file(str(file_path), self._bucket, s3_key)
                logger.info(f"Uploaded {file_path.name} -> s3://{self._bucket}/{s3_key}")
                return True

            except ClientError as e:
                error_code = e.response.get("Error", {}).get("Code", "")
                status_code = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)

                if error_code in _RETRYABLE_S3_ERRORS or status_code in _RETRYABLE_STATUS_CODES:
                    wait = self._retry_backoff * (2 ** (attempt - 1))
                    logger.warning(
                        f"S3 error (attempt {attempt}/{self._max_retries}): "
                        f"{error_code} ({status_code}). Retrying in {wait}s..."
                    )
                    time.sleep(wait)
                else:
                    # Non-retryable S3 error (e.g., AccessDenied, NoSuchBucket)
                    logger.error(f"Non-retryable S3 error: {error_code} ({status_code}) for {s3_key}")
                    return False

            except (EndpointConnectionError, ConnectionClosedError, ConnectionError) as e:
                wait = self._retry_backoff * (2 ** (attempt - 1))
                logger.warning(
                    f"Connection error (attempt {attempt}/{self._max_retries}): "
                    f"{type(e).__name__}. Retrying in {wait}s..."
                )
                time.sleep(wait)

        logger.error(f"All {self._max_retries} retries exhausted for {s3_key}")
        return False

    # ------------------------------------------------------------------
    # Retry queue
    # ------------------------------------------------------------------
    def _enqueue_failed(self, items: list[dict]) -> None:
        """Append failed uploads to the retry queue file."""
        existing = self._read_retry_queue()
        existing.extend(items)
        self._retry_queue_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self._retry_queue_path, "w") as f:
            json.dump(existing, f, indent=2)
        logger.info(f"Queued {len(items)} items for retry (total queue: {len(existing)})")

    def _read_retry_queue(self) -> list[dict]:
        """Read the retry queue file."""
        if not self._retry_queue_path.exists():
            return []
        with open(self._retry_queue_path) as f:
            return json.load(f)

    def retry_failed_uploads(self) -> dict:
        """
        Retry all items in the retry queue.
        Returns summary: {"retried": N, "succeeded": N, "still_failed": N}
        """
        queue = self._read_retry_queue()
        if not queue:
            logger.info("Retry queue is empty")
            return {"retried": 0, "succeeded": 0, "still_failed": 0}

        logger.info(f"Retrying {len(queue)} queued uploads...")
        succeeded = []
        still_failed = []

        for item in queue:
            file_path = Path(item["local_path"])
            s3_key = item["s3_key"]

            if not file_path.exists():
                logger.warning(f"Queued file no longer exists: {file_path}")
                continue

            if self._upload_with_retry(file_path, s3_key):
                succeeded.append(item)
            else:
                item["retry_count"] = item.get("retry_count", 0) + 1
                item["last_retry_at"] = datetime.now(timezone.utc).isoformat()
                still_failed.append(item)

        # Update queue with only still-failed items
        if still_failed:
            with open(self._retry_queue_path, "w") as f:
                json.dump(still_failed, f, indent=2)
        elif self._retry_queue_path.exists():
            self._retry_queue_path.unlink()

        result = {
            "retried": len(queue),
            "succeeded": len(succeeded),
            "still_failed": len(still_failed),
        }
        logger.info(f"Retry result: {result}")
        return result

    def get_queue_status(self) -> dict:
        """Get current retry queue status."""
        queue = self._read_retry_queue()
        return {
            "queued_items": len(queue),
            "tables": list({item.get("table_name", "unknown") for item in queue}),
            "oldest": queue[0].get("queued_at") if queue else None,
        }
