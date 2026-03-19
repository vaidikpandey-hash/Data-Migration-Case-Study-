"""
DAG 05: Menu Images Batch Ingestion
Pattern: Excel manifest + image files from restaurant uploads
Source: source/batch_files/menu_uploads/restaurant_*/
Schedule: Daily (1 AM)

Ingestion pattern:
    Scan restaurant upload directories for Excel manifests + images.
    Read manifests, compute image file hashes for dedup.
    Copy images to bronze, write enriched manifest as Parquet.
"""

import hashlib
import shutil
from datetime import timedelta
from pathlib import Path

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
from common.quality_checks import check_no_null_keys, check_not_empty
from common.schema_registry import detect_and_handle_drift
from common.lineage_datasets import MENU_MANIFEST_SOURCE, MENU_IMAGES_BRONZE, MENU_IMAGES_S3
from common.ol_extractors import emit_dag05_lineage


def _file_hash(filepath: Path) -> str:
    """Compute MD5 hash of a file for dedup detection."""
    h = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


@dag(
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2024, 1, 1),
    catchup=False,
    tags=["bronze", "batch_files", "excel", "images"],
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    doc_md=__doc__,
)
def dag_05_menu_images_batch():

    @task
    def scan_uploads():
        """Discover restaurant upload directories with manifests."""
        config = get_config()
        upload_root = resolve_path(config["sources"]["menu_images"]["upload_path"])

        restaurants = []
        for rest_dir in sorted(upload_root.iterdir()):
            if not rest_dir.is_dir():
                continue
            manifest = rest_dir / "menu_manifest.xlsx"
            if manifest.exists():
                restaurants.append({
                    "restaurant_id": rest_dir.name,
                    "dir_path": str(rest_dir),
                    "manifest_path": str(manifest),
                })

        print(f"Found {len(restaurants)} restaurant uploads with manifests")
        return restaurants

    @task(inlets=[MENU_MANIFEST_SOURCE])
    def read_manifests(restaurants: list[dict]):
        """Read all Excel manifests and combine with file metadata."""
        all_records = []
        for rest in restaurants:
            df = pd.read_excel(rest["manifest_path"], sheet_name="menu_items")
            df["restaurant_id"] = rest["restaurant_id"]

            # Compute image file metadata
            images_dir = Path(rest["dir_path"]) / "images"
            file_sizes = []
            file_extensions = []
            image_hashes = []

            for _, row in df.iterrows():
                img_name = row.get("image_filename", "")
                img_path = images_dir / img_name if img_name else None

                if img_path and img_path.exists():
                    file_sizes.append(img_path.stat().st_size)
                    file_extensions.append(img_path.suffix.lower())
                    image_hashes.append(_file_hash(img_path))
                else:
                    file_sizes.append(0)
                    file_extensions.append("")
                    image_hashes.append("")

            df["_file_size_bytes"] = file_sizes
            df["_file_extension"] = file_extensions
            df["_image_hash"] = image_hashes

            all_records.extend(df.to_dict(orient="records"))

        print(f"Read {len(all_records)} menu items across {len(restaurants)} restaurants")
        return all_records

    @task
    def validate(records: list[dict]):
        """Validate manifest data."""
        if not records:
            print("No menu items found")
            return records

        df = pd.DataFrame(records)
        check_not_empty(df, "menu_images_batch")
        check_no_null_keys(df, ["restaurant_id", "item_name", "price"])
        return records

    @task(outlets=[MENU_IMAGES_BRONZE])
    def load_to_bronze(records: list[dict], restaurants: list[dict], **context):
        """Write manifest Parquet and copy images to bronze."""
        if not records:
            print("No records to load")
            return

        config = get_config()
        source_config = config["sources"]["menu_images"]
        execution_date = context.get("logical_date") or pendulum.now("UTC")

        df = pd.DataFrame(records)
        df = detect_and_handle_drift(df, source_config["table"])

        # Standard metadata
        batch_id = generate_batch_id("dag_05_menu_images_batch", execution_date)
        df = enrich_metadata(
            df,
            source_system=source_config["source_system"],
            batch_id=batch_id,
            file_name="menu_manifest.xlsx",
        )

        # Write manifest Parquet
        bronze_path = build_bronze_path(source_config["table"], execution_date)
        write_bronze_parquet(df, bronze_path, f"manifest_{batch_id}.parquet")

        # Copy images to bronze organized by restaurant
        bronze_base = resolve_path(config["bronze_root"]) / source_config["table"]
        for rest in restaurants:
            src_images = Path(rest["dir_path"]) / "images"
            if not src_images.exists():
                continue
            dst_images = bronze_base / rest["restaurant_id"] / "images"
            dst_images.mkdir(parents=True, exist_ok=True)

            for img_file in src_images.iterdir():
                if img_file.is_file():
                    shutil.copy2(str(img_file), str(dst_images / img_file.name))

        print(f"Loaded manifest ({len(df)} items) and images to bronze")
        return str(bronze_base)

    @task(inlets=[MENU_IMAGES_BRONZE], outlets=[MENU_IMAGES_S3])
    def push_to_s3(bronze_dir: str):
        """Upload batch data (manifest + images) to S3."""
        if bronze_dir is None:
            print("No data to push to S3")
            return
        s3 = S3Destination()
        s3_uri = s3.push(bronze_dir, "menu_images_batch")
        if s3_uri:
            print(f"Pushed batch data to S3: {s3_uri}")

    @task
    def emit_lineage():
        emit_dag05_lineage()

    # Task flow
    restaurants = scan_uploads()
    records = read_manifests(restaurants)
    validated = validate(records)
    bronze_dir = load_to_bronze(validated, restaurants)
    s3 = push_to_s3(bronze_dir)
    s3 >> emit_lineage()


dag_05_menu_images_batch()
