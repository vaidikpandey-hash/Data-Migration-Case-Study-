"""
OpenLineage Dataset Emitter for Swish Bronze DAGs.

The default Airflow OL provider tracks jobs (DAGs/tasks) automatically
but doesn't extract dataset info from TaskFlow Asset inlets/outlets.

This module emits explicit dataset lineage events per DAG so Marquez
shows the full data flow graph: source → bronze → S3.
"""

import uuid
from datetime import datetime, timezone
from functools import lru_cache

from openlineage.client.client import OpenLineageClient
from openlineage.client.run import (
    InputDataset,
    Job,
    OutputDataset,
    Run,
    RunEvent,
    RunState,
)

NAMESPACE = "swish_bronze"


@lru_cache(maxsize=1)
def _client():
    return OpenLineageClient()


def emit_dataset_lineage(
    dag_id: str,
    task_id: str,
    inputs: list[tuple[str, str]],
    outputs: list[tuple[str, str]],
):
    """
    Emit an OL COMPLETE event with input/output datasets.

    Args:
        dag_id: DAG identifier (e.g. "dag_01_locations_full_load")
        task_id: Task identifier (e.g. "extract", "enrich_and_load")
        inputs: List of (namespace, dataset_name) tuples
        outputs: List of (namespace, dataset_name) tuples
    """
    _client().emit(RunEvent(
        eventType=RunState.COMPLETE,
        eventTime=datetime.now(timezone.utc).isoformat(),
        run=Run(runId=str(uuid.uuid4())),
        job=Job(namespace=NAMESPACE, name=f"{dag_id}.{task_id}"),
        producer="https://github.com/swish/bronze-layer",
        inputs=[InputDataset(namespace=ns, name=n) for ns, n in inputs],
        outputs=[OutputDataset(namespace=ns, name=n) for ns, n in outputs],
    ))


# ============================================================
# Pre-built lineage emitters for each DAG
# Call these from the last task in each DAG's flow
# ============================================================

def emit_dag01_lineage():
    """DAG 01: SQLite locations → Bronze → S3"""
    emit_dataset_lineage("dag_01_locations_full_load", "extract",
        inputs=[("swish_ops_db", "locations")], outputs=[])
    emit_dataset_lineage("dag_01_locations_full_load", "enrich_and_load",
        inputs=[("swish_ops_db", "locations")],
        outputs=[("bronze", "locations_full_snapshot")])
    emit_dataset_lineage("dag_01_locations_full_load", "push_to_s3",
        inputs=[("bronze", "locations_full_snapshot")],
        outputs=[("s3://dump-s3-migration", "migration/locations_full_snapshot")])


def emit_dag02_lineage():
    """DAG 02: SQLite orders → Bronze → S3"""
    emit_dataset_lineage("dag_02_orders_incremental", "extract",
        inputs=[("swish_orders_db", "orders")], outputs=[])
    emit_dataset_lineage("dag_02_orders_incremental", "enrich_and_load",
        inputs=[("swish_orders_db", "orders")],
        outputs=[("bronze", "orders_incremental")])
    emit_dataset_lineage("dag_02_orders_incremental", "push_to_s3",
        inputs=[("bronze", "orders_incremental")],
        outputs=[("s3://dump-s3-migration", "migration/orders_incremental")])


def emit_dag03_lineage():
    """DAG 03: CDC JSONL → Bronze → S3"""
    emit_dataset_lineage("dag_03_order_status_cdc", "extract",
        inputs=[("cdc_log", "order_changes.jsonl")], outputs=[])
    emit_dataset_lineage("dag_03_order_status_cdc", "enrich_and_load",
        inputs=[("cdc_log", "order_changes.jsonl")],
        outputs=[("bronze", "order_status_cdc")])
    emit_dataset_lineage("dag_03_order_status_cdc", "push_to_s3",
        inputs=[("bronze", "order_status_cdc")],
        outputs=[("s3://dump-s3-migration", "migration/order_status_cdc")])


def emit_dag04_lineage():
    """DAG 04: GPS CSV stream → Bronze → S3"""
    emit_dataset_lineage("dag_04_rider_location_stream", "extract_and_combine",
        inputs=[("streaming", "rider_gps")], outputs=[])
    emit_dataset_lineage("dag_04_rider_location_stream", "enrich_and_load",
        inputs=[("streaming", "rider_gps")],
        outputs=[("bronze", "rider_location_stream")])
    emit_dataset_lineage("dag_04_rider_location_stream", "push_to_s3",
        inputs=[("bronze", "rider_location_stream")],
        outputs=[("s3://dump-s3-migration", "migration/rider_location_stream")])


def emit_dag05_lineage():
    """DAG 05: Excel manifests + images → Bronze → S3"""
    emit_dataset_lineage("dag_05_menu_images_batch", "read_manifests",
        inputs=[("restaurant_portal", "menu_uploads")], outputs=[])
    emit_dataset_lineage("dag_05_menu_images_batch", "load_to_bronze",
        inputs=[("restaurant_portal", "menu_uploads")],
        outputs=[("bronze", "menu_images_batch")])
    emit_dataset_lineage("dag_05_menu_images_batch", "push_to_s3",
        inputs=[("bronze", "menu_images_batch")],
        outputs=[("s3://dump-s3-migration", "migration/menu_images_batch")])


def emit_dag06_lineage():
    """DAG 06: Weather API → Bronze → S3"""
    emit_dataset_lineage("dag_06_weather_api", "fetch_weather",
        inputs=[("openweathermap_api", "weather_data")], outputs=[])
    emit_dataset_lineage("dag_06_weather_api", "enrich_and_load",
        inputs=[("openweathermap_api", "weather_data")],
        outputs=[("bronze", "weather_api")])
    emit_dataset_lineage("dag_06_weather_api", "push_to_s3",
        inputs=[("bronze", "weather_api")],
        outputs=[("s3://dump-s3-migration", "migration/weather_api")])


def emit_dag07_lineage():
    """DAG 07: Excel campaigns → Bronze → S3"""
    emit_dataset_lineage("dag_07_brand_campaign_api", "extract",
        inputs=[("ad_platform_excel", "brand_campaigns.xlsx")], outputs=[])
    emit_dataset_lineage("dag_07_brand_campaign_api", "enrich_and_load",
        inputs=[("ad_platform_excel", "brand_campaigns.xlsx")],
        outputs=[("bronze", "brand_campaign_api")])
    emit_dataset_lineage("dag_07_brand_campaign_api", "push_to_s3",
        inputs=[("bronze", "brand_campaign_api")],
        outputs=[("s3://dump-s3-migration", "migration/brand_campaign_api")])


def emit_dag08_lineage():
    """DAG 08: Server logs → Bronze → S3"""
    emit_dataset_lineage("dag_08_server_logs", "extract",
        inputs=[("swish_backend", "server_access.log")], outputs=[])
    emit_dataset_lineage("dag_08_server_logs", "enrich_and_load",
        inputs=[("swish_backend", "server_access.log")],
        outputs=[("bronze", "server_logs")])
    emit_dataset_lineage("dag_08_server_logs", "push_to_s3",
        inputs=[("bronze", "server_logs")],
        outputs=[("s3://dump-s3-migration", "migration/server_logs")])


def emit_dag09_lineage():
    """DAG 09: Excel marketing events → Bronze → S3"""
    emit_dataset_lineage("dag_09_marketing_events", "extract",
        inputs=[("swish_marketing_platform", "marketing_events.xlsx")], outputs=[])
    emit_dataset_lineage("dag_09_marketing_events", "enrich_and_load",
        inputs=[("swish_marketing_platform", "marketing_events.xlsx")],
        outputs=[("bronze", "marketing_events"),
                 ("s3://dump-s3-migration", "migration/marketing_events")])
