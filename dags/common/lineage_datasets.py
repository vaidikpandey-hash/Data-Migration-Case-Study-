"""
Centralized OpenLineage dataset definitions for all Swish Bronze DAGs.

Each dataset is defined as an Airflow Asset so OpenLineage can track:
  - Which DAG produces which dataset (outlets)
  - Which DAG consumes which dataset (inlets)
  - Full lineage graph across all 9 DAGs

Usage in DAGs:
    from common.lineage_datasets import LOCATIONS_SOURCE, LOCATIONS_BRONZE, LOCATIONS_S3
    @task(inlets=[LOCATIONS_SOURCE], outlets=[LOCATIONS_BRONZE])
    def enrich_and_load(...): ...
"""

from airflow.sdk import Asset

# ============================================================
# DAG 01: Locations Full Load
# ============================================================
LOCATIONS_SOURCE = Asset("sqlite://swish_ops_db/locations")
LOCATIONS_BRONZE = Asset("file://bronze/locations_full_snapshot")
LOCATIONS_S3 = Asset("s3://dump-s3-migration/migration/locations_full_snapshot")

# ============================================================
# DAG 02: Orders Incremental
# ============================================================
ORDERS_SOURCE = Asset("sqlite://swish_orders_db/orders")
ORDERS_BRONZE = Asset("file://bronze/orders_incremental")
ORDERS_S3 = Asset("s3://dump-s3-migration/migration/orders_incremental")

# ============================================================
# DAG 03: Order Status CDC
# ============================================================
ORDER_STATUS_CDC_SOURCE = Asset("file://source/cdc_log/order_changes.jsonl")
ORDER_STATUS_CDC_BRONZE = Asset("file://bronze/order_status_cdc")
ORDER_STATUS_CDC_S3 = Asset("s3://dump-s3-migration/migration/order_status_cdc")

# ============================================================
# DAG 04: Rider Location Stream
# ============================================================
RIDER_GPS_SOURCE = Asset("file://source/streaming/rider_gps")
RIDER_LOCATION_BRONZE = Asset("file://bronze/rider_location_stream")
RIDER_LOCATION_S3 = Asset("s3://dump-s3-migration/migration/rider_location_stream")

# ============================================================
# DAG 05: Menu Images Batch
# ============================================================
MENU_MANIFEST_SOURCE = Asset("file://source/batch_files/menu_uploads")
MENU_IMAGES_BRONZE = Asset("file://bronze/menu_images_batch")
MENU_IMAGES_S3 = Asset("s3://dump-s3-migration/migration/menu_images_batch")

# ============================================================
# DAG 06: Weather API
# ============================================================
WEATHER_API_SOURCE = Asset("https://api.openweathermap.org/data/2.5/weather")
WEATHER_BRONZE = Asset("file://bronze/weather_api")
WEATHER_S3 = Asset("s3://dump-s3-migration/migration/weather_api")

# ============================================================
# DAG 07: Brand Campaigns
# ============================================================
CAMPAIGNS_SOURCE = Asset("file://source/excel/brand_campaigns.xlsx")
CAMPAIGNS_BRONZE = Asset("file://bronze/brand_campaign_api")
CAMPAIGNS_S3 = Asset("s3://dump-s3-migration/migration/brand_campaign_api")

# ============================================================
# DAG 08: Server Logs
# ============================================================
SERVER_LOGS_SOURCE = Asset("file://source/logs/server_access.log")
SERVER_LOGS_BRONZE = Asset("file://bronze/server_logs")
SERVER_LOGS_S3 = Asset("s3://dump-s3-migration/migration/server_logs")

# ============================================================
# DAG 09: Marketing Events
# ============================================================
MARKETING_EVENTS_SOURCE = Asset("file://source/excel/marketing_events.xlsx")
MARKETING_EVENTS_BRONZE = Asset("file://bronze/marketing_events")
MARKETING_EVENTS_S3 = Asset("s3://dump-s3-migration/migration/marketing_events")
