# Swish Food Delivery -- Bronze Layer Data Ingestion

## Table of Contents

1. [Use Case](#1-use-case)
2. [Architecture](#2-architecture)
3. [Implementation](#3-implementation)
4. [Conclusion](#4-conclusion)

---

## 1. Use Case

### 1.1 Business Context

Swish is a food delivery platform operating across 10 Indian cities (Mumbai, Delhi, Bangalore, Hyderabad, Chennai, Pune, Kolkata, Jaipur, Ahmedabad, Lucknow). Like any modern delivery platform, Swish generates data from multiple operational systems -- order transactions, rider GPS tracking, restaurant menus, backend server logs, marketing campaigns, and external APIs.

### 1.2 Problem Statement

All operational data streams need to be captured in **raw format** into a centralized data lake (Bronze layer) before any transformation or analytics. The challenge is that data arrives through **8 different ingestion patterns**, each with its own source system, format, frequency, and reliability characteristics.

### 1.3 Data Streams

| # | Data Stream | Source System | Volume | Frequency |
|---|-------------|---------------|--------|-----------|
| 1 | **Serviceable Locations** | Operational Database (SQLite) | 200 records | Monthly refresh |
| 2 | **Order Transactions** | Transactional Database (SQLite) | 5,000+ orders | Every 30 minutes |
| 3 | **Order Status Changes** | CDC Log (JSONL) | 500+ events | Every 3 hours |
| 4 | **Rider GPS Tracking** | Streaming via Kafka | 1,000+ pings/batch | Every 15 minutes |
| 5 | **Restaurant Menu Images** | File Upload (Excel + Images) | 100+ items/day | Daily |
| 6 | **Weather Data** | External HTTP API | 8 cities | Weekly |
| 7 | **Brand Campaigns** | Excel Spreadsheet | 15-65 campaigns | Monthly |
| 8 | **Backend Server Logs** | Raw Log File via Kafka | 5,000+ lines | Every 15 minutes |
| 9 | **Marketing Events** | Excel Spreadsheet | 30 events | Monthly |

### 1.4 Ingestion Patterns Covered

```
Full Load            -- Complete table refresh (Locations)
Incremental Load     -- Timestamp watermark-based delta (Orders)
Change Data Capture  -- Debezium-style I/U/D event log (Order Status)
Streaming            -- Kafka micro-batch consumption (Rider GPS)
Batch File           -- Excel manifest + binary files (Menu Images)
API Ingestion        -- Live HTTP API with fallback (Weather)
Log Parsing          -- Unstructured text to structured Parquet (Server Logs)
Event Data           -- Conditional branching logic (Marketing Events)
```

---

## 2. Architecture

### 2.1 High-Level Architecture

```
                    +-------------------+
                    |  Operational      |
                    |  Systems          |
                    +-------------------+
                            |
          +-----------------+-----------------+
          |         |          |              |
     +--------+ +--------+ +--------+  +----------+
     |SQLite  | |Excel   | |Log     |  |External  |
     |  DBs   | |Files   | |Files   |  |  APIs    |
     +--------+ +--------+ +--------+  +----------+
          |         |          |              |
          +----+----+----+-----+----+---------+
               |         |         |
         +-----v---+ +---v-----+ +-v--------+
         | Airflow | | Kafka   | | Mock     |
         | DAGs    | | Broker  | | Weather  |
         | (9 DAGs)| | (2 topics)| API     |
         +---------+ +---------+ +---------+
               |         |         |
               +----+----+---------+
                    |
              +-----v------+
              |  Bronze     |
              |  Layer      |
              |  (Parquet)  |
              +-----+------+
                    |
         +----------+-----------+
         |                      |
   +-----v------+        +-----v------+
   | S3 Bucket  |        | Local      |
   | (7 tables) |        | Bronze     |
   +------------+        | (all 9)    |
                          +------------+
```

### 2.2 Infrastructure Components

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Orchestrator** | Apache Airflow 3.0.1 | DAG scheduling, task execution, monitoring |
| **Executor** | CeleryExecutor + Redis | Distributed task execution |
| **Metadata DB** | PostgreSQL 16 | Airflow metadata storage |
| **Message Broker** | Apache Kafka 7.6.0 (Confluent) | Real-time streaming for GPS + Logs |
| **Coordination** | Apache Zookeeper 7.6.0 | Kafka cluster coordination |
| **Object Storage** | AWS S3 | Remote data lake storage |
| **Mock API** | Python HTTP Server | Simulated OpenWeatherMap API |
| **Container Runtime** | Docker Compose | Local development environment |

### 2.3 Docker Services

```
docker-compose.yaml
  |
  +-- postgres           (Airflow metadata)
  +-- redis              (Celery broker)
  +-- zookeeper          (Kafka coordination)
  +-- kafka              (Message broker)
  +-- kafka-init         (Topic creation)
  +-- mock-weather-api   (Simulated weather API on port 5050)
  +-- airflow-apiserver  (UI + REST API on port 8080)
  +-- airflow-scheduler  (DAG scheduling)
  +-- airflow-dag-processor
  +-- airflow-worker     (Task execution)
  +-- airflow-triggerer  (Async triggers)
  +-- airflow-init       (Database migration + user setup)
```

### 2.4 Project Structure

```
migration_caseStudy_Swish/
+-- config/
|   +-- bronze_config.yaml         # Centralized configuration
+-- dags/
|   +-- common/
|   |   +-- bronze_utils.py        # Shared utilities (paths, metadata, parquet, watermarks)
|   |   +-- quality_checks.py      # Data validation functions
|   +-- destination/
|   |   +-- s3_destination.py      # S3 upload with retry queue
|   +-- middleware/
|   |   +-- kafka_consumer.py      # Kafka consumer (file + real broker modes)
|   +-- dag_01 ... dag_09          # 9 Airflow DAGs
+-- source/
|   +-- seed_sources.py            # Data generation script
|   +-- mock_weather_api.py        # Mock API server
|   +-- databases/                 # SQLite (swish_ops.db, swish_orders.db)
|   +-- cdc_log/                   # order_changes.jsonl
|   +-- streaming/rider_gps/       # GPS CSV files
|   +-- batch_files/menu_uploads/  # Excel manifests + images
|   +-- excel/                     # Campaign + event spreadsheets
|   +-- logs/                      # server_access.log
|   +-- api_cache/                 # Weather JSON fallback
+-- bronze/                        # Output: Hive-partitioned Parquet
+-- staging/                       # Temporary landing zone
+-- docs/                          # Documentation
+-- tests/                         # Unit tests
+-- docker-compose.yaml
+-- .env                           # AWS credentials (gitignored)
```

### 2.5 Data Flow Per DAG

```
DAG 01 (Locations):     SQLite ------> Bronze Parquet ------> S3
DAG 02 (Orders):        SQLite ------> Bronze Parquet ------> S3
DAG 03 (CDC):           JSONL  ------> Bronze Parquet ------> S3
DAG 04 (Rider GPS):     Kafka/CSV ---> Bronze Parquet         (no S3)
DAG 05 (Menu Images):   Excel+IMG ---> Bronze Parquet+IMG --> S3
DAG 06 (Weather):       HTTP API ----> Bronze Parquet ------> S3
DAG 07 (Campaigns):     Excel -------> Bronze Parquet ------> S3
DAG 08 (Server Logs):   Kafka/Log ---> Bronze Parquet         (no S3)
DAG 09 (Events):        Excel -------> Bronze Parquet ------> S3
```

### 2.6 S3 Destination Architecture

```
s3://dump-s3-migration/migration/
  +-- locations_full_snapshot/snapshot=YYYY-MM-DD/data.parquet
  +-- orders_incremental/year=YYYY/month=MM/day=DD/batch.parquet
  +-- order_status_cdc/year=YYYY/month=MM/day=DD/hour=HH/batch.parquet
  +-- menu_images_batch/restaurant_NNN/images/...
  +-- weather_api/year=YYYY/month=MM/day=DD/hour=HH/batch.parquet
  +-- brand_campaign_api/year=YYYY/month=MM/day=DD/batch.parquet
  +-- marketing_events/year=YYYY/month=MM/day=DD/batch.parquet
```

The `S3Destination` class handles all uploads with:
- **Retry with exponential backoff** (3 retries, 5s/10s/20s) for S3-side errors (5xx, throttling)
- **Retry queue** (`bronze/_s3_retry_queue.json`) for persistent failures
- **Selective upload** -- only configured tables are pushed (7 of 9)

### 2.7 Kafka Middleware Architecture

```
                   Kafka Broker (kafka:9092)
                   +-------------------------+
                   | swish.rider.gps   (3p)  |  <-- Rider GPS pings
                   | swish.backend.logs (3p) |  <-- Server log events
                   +-------------------------+
                              |
                    KafkaSource class
                   (middleware/kafka_consumer.py)
                              |
                   +----------+----------+
                   |                     |
            "file" mode             "kafka" mode
         (current default)       (when broker active)
                   |                     |
            Read CSV/log          confluent-kafka
            files locally          Consumer API
                   |                     |
                   +----------+----------+
                              |
                     DAG 04 / DAG 08
                   (every 15 minutes)
```

**Dual-mode design**: Same `KafkaSource` API works in both file simulation and real Kafka. Switch by changing `mode: "file"` to `mode: "kafka"` in `bronze_config.yaml`.

---

## 3. Implementation

### 3.1 Source Data Setup

All source data is created by `source/seed_sources.py`:

| Source | Records | Key Details |
|--------|---------|-------------|
| `swish_ops.db` (locations) | 200 | 10 cities x 5 zones x 4 per zone |
| `swish_orders.db` (orders) | 5,000 | 6 order statuses, 5 payment methods |
| `swish_orders.db` (order_items) | ~15,000 | 20 Indian food items |
| `order_changes.jsonl` | ~500 | Debezium-style CDC with I/U/D ops |
| `rider_gps/*.csv` | 10 files, ~1,000 pings | 200 riders, Indian coordinates |
| `menu_uploads/` | 10 restaurants | Excel manifests + placeholder images |
| `brand_campaigns.xlsx` | 65 campaigns | Active + historical sheets |
| `marketing_events.xlsx` | ~30 events | Festival, seasonal, flash sales |
| `server_access.log` | 5,000 lines | Apache Combined Log Format |
| `weather_sample.json` | 8 cities | Cached API fallback |

### 3.2 DAG Implementation Details

#### DAG 01: Locations Full Load

```
Pattern:   Full snapshot replace
Source:    SQLite -> SELECT * FROM locations
Schedule:  Monthly (1st, 2 AM)
Partition: snapshot=YYYY-MM-DD
Enrichment: _record_hash (SHA256 for change detection)
S3 Push:   Yes
```

**Task Flow:** `extract -> validate -> enrich_and_load -> push_to_s3`

#### DAG 02: Orders Incremental

```
Pattern:   Timestamp watermark
Source:    SQLite -> SELECT * FROM orders WHERE updated_at > ?
Schedule:  Every 30 minutes
Partition: year/month/day
Enrichment: _is_late_arriving (created_at > 24h before ingestion)
State:     _watermark.json tracks last max(updated_at)
S3 Push:   Yes
```

**Task Flow:** `get_watermark -> extract -> validate -> enrich_and_load -> push_to_s3 -> update_wm`

#### DAG 03: Order Status CDC

```
Pattern:   JSONL line-based offset tracking
Source:    order_changes.jsonl (Debezium-style)
Schedule:  Every 3 hours
Partition: year/month/day/hour
Enrichment: _cdc_sequence_no, _event_type (INSERT/UPDATE/DELETE)
State:     _offset.json tracks last processed line
S3 Push:   Yes
```

**Task Flow:** `extract -> validate -> enrich_and_load -> push_to_s3 -> update_cdc_offset`

#### DAG 04: Rider Location Stream

```
Pattern:   Micro-batch from Kafka (file-simulated)
Source:    CSV files in source/streaming/rider_gps/
Schedule:  Every 15 minutes
Partition: year/month/day/hour/minute_bucket (fine-grained)
Enrichment: _is_valid_coords (Indian bounds), _city_zone (nearest city)
State:     _processed_files.json tracks consumed files
S3 Push:   No (Kafka stream)
```

**Task Flow:** `detect_new_files -> extract_and_combine -> validate -> enrich_and_load -> mark_processed`

#### DAG 05: Menu Images Batch

```
Pattern:   Excel manifest + binary image files
Source:    source/batch_files/menu_uploads/restaurant_*/
Schedule:  Daily (1 AM)
Partition: year/month/day
Enrichment: _file_size_bytes, _file_extension, _image_hash (MD5 dedup)
S3 Push:   Yes (manifest + images)
```

**Task Flow:** `scan_uploads -> read_manifests -> validate -> load_to_bronze -> push_to_s3`

#### DAG 06: Weather API

```
Pattern:   Live HTTP API with cached fallback
Source:    Mock OpenWeatherMap API (8 Indian cities)
Schedule:  Weekly (Sunday 2 AM)
Partition: year/month/day/hour
Enrichment: _api_response_code, _api_latency_ms
Fallback:  Uses source/api_cache/weather_sample.json if no API key
S3 Push:   Yes
```

**Task Flow:** `fetch_weather -> validate -> enrich_and_load -> push_to_s3`

#### DAG 07: Brand Campaigns

```
Pattern:   Excel file with business logic enrichment
Source:    source/excel/brand_campaigns.xlsx (sheet: active_campaigns)
Schedule:  Monthly (1st, 6 AM)
Partition: year/month/day
Enrichment: _is_active, _days_remaining
Validation: start_date <= end_date
S3 Push:   Yes
```

**Task Flow:** `extract -> validate -> enrich_and_load -> push_to_s3`

#### DAG 08: Server Logs

```
Pattern:   Raw text log parsing via Kafka (file-simulated)
Source:    source/logs/server_access.log (Apache Combined Format)
Schedule:  Every 15 minutes
Partition: year/month/day
Enrichment: _log_level (INFO/WARN/ERROR), _is_error, _endpoint_category
Parsing:   Regex-based Apache log parser
State:     _offset.json tracks last processed line
S3 Push:   No (Kafka stream)
```

**Task Flow:** `extract -> parse_logs -> validate -> enrich_and_load -> update_log_offset`

#### DAG 09: Marketing Events

```
Pattern:   Excel with conditional branching (@task.branch)
Source:    source/excel/marketing_events.xlsx (sheet: all_events)
Schedule:  Monthly (1st, 5 AM)
Partition: year/month/day
Enrichment: _is_upcoming, _is_expired, _is_active, _overlap_flag
Branching: Skip load if no upcoming events exist
S3 Push:   Yes (inline in enrich_and_load)
```

**Task Flow:** `extract -> check_upcoming_events -> [enrich_and_load | skip_load] -> summary`

### 3.3 Data Enrichment Strategy

Every record in Bronze gets 4 standard metadata columns:

```
_ingestion_time    -- UTC timestamp when pipeline ran
_source_system     -- Origin system identifier
_batch_id          -- Deterministic run ID (dag_id_YYYYmmdd_HHMMSS)
_file_name         -- Source file or table name
```

Additionally, each dataset gets contextual enrichment:

| Dataset | Extra Fields | Purpose |
|---------|-------------|---------|
| Locations | `_record_hash` | SHA256 hash of all columns for snapshot-to-snapshot change detection |
| Orders | `_is_late_arriving` | Flag orders created >24h before ingestion time |
| CDC Events | `_cdc_sequence_no`, `_event_type` | Sequence ordering + human-readable operation type |
| Rider GPS | `_is_valid_coords`, `_city_zone` | Coordinate validation + nearest city mapping |
| Menu Images | `_file_size_bytes`, `_file_extension`, `_image_hash` | File integrity and dedup detection |
| Weather | `_api_response_code`, `_api_latency_ms` | API health monitoring |
| Campaigns | `_is_active`, `_days_remaining` | Business logic: campaign lifecycle status |
| Server Logs | `_log_level`, `_is_error`, `_endpoint_category` | Log classification and endpoint categorization |
| Events | `_is_upcoming`, `_is_expired`, `_overlap_flag` | Temporal status + overlapping campaign detection |

### 3.4 Quality Checks

Every DAG validates data before loading to Bronze:

- `check_not_empty` -- Fails pipeline if no data extracted
- `check_no_null_keys` -- Ensures primary/foreign keys are not null
- `check_row_count_range` -- Warns on unexpected data volumes
- `check_schema_match` -- Validates expected columns exist
- `check_valid_values` -- Ensures categorical columns have valid entries
- `check_date_order` -- Warns if date ranges are inverted

### 3.5 Storage Format

- **Format:** Apache Parquet with Snappy compression
- **Partitioning:** Hive-style (`year=YYYY/month=MM/day=DD/`)
- **Granularity varies by frequency:**
  - Monthly DAGs: `snapshot=YYYY-MM-DD/`
  - Daily/3-hourly DAGs: `year/month/day/`
  - Hourly DAGs: `year/month/day/hour/`
  - Streaming DAGs: `year/month/day/hour/minute_bucket/`

### 3.6 S3 Retry Mechanism

The `S3Destination` class implements production-grade reliability:

```
Upload attempt
    |
    +-- Success -> return S3 URI
    |
    +-- S3-side error (5xx, throttling, connection) -> retry
    |       |
    |       +-- Retry 1 (wait 5s)
    |       +-- Retry 2 (wait 10s)
    |       +-- Retry 3 (wait 20s)
    |       |
    |       +-- All retries exhausted -> queue to _s3_retry_queue.json
    |
    +-- Client-side error (403, 404) -> fail immediately (no retry)
```

Queued items can be replayed via `S3Destination.retry_failed_uploads()`.

### 3.7 Schedule Summary

| DAG | Schedule | Cron | S3 | Kafka |
|-----|----------|------|----|-------|
| 01 Locations | Monthly | `0 2 1 * *` | Yes | -- |
| 02 Orders | Every 30 min | `*/30 * * * *` | Yes | -- |
| 03 CDC | Every 3 hours | `0 */3 * * *` | Yes | -- |
| 04 Rider GPS | Every 15 min | `*/15 * * * *` | No | Yes |
| 05 Menu Images | Daily | `0 1 * * *` | Yes | -- |
| 06 Weather | Weekly | `0 2 * * 0` | Yes | -- |
| 07 Campaigns | Monthly | `0 6 1 * *` | Yes | -- |
| 08 Server Logs | Every 15 min | `*/15 * * * *` | No | Yes |
| 09 Events | Monthly | `0 5 1 * *` | Yes | -- |

### 3.8 Schema Evolution / Data Drift Detection

Every DAG runs schema drift detection before writing to Bronze. The system **never fails** on schema changes — it accepts new columns, fills missing ones with nulls, and tracks everything.

**How it works:**

```
Incoming DataFrame
        |
   detect_and_handle_drift(df, table_name)
        |
   +----+----+
   |         |
First run?  Compare vs baseline
   |         |
Create      Detect 3 types of drift:
baseline     - New columns (accept, log WARNING)
(v1)         - Missing columns (fill NULL, log WARNING)
             - Column order changed (reorder, log WARNING)
             |
        Auto-evolve baseline
        Add 5 metadata columns
        Append to history
             |
   Return enriched DataFrame
   (flows to Parquet + S3)
```

**Drift metadata columns** (added to every record):

| Column | Type | Description |
|--------|------|-------------|
| `_schema_drift_detected` | bool | True if any drift found |
| `_schema_version` | int | Schema version (increments on each drift) |
| `_new_columns` | str | Comma-separated names of new columns |
| `_missing_columns` | str | Comma-separated names of missing columns (filled with NULL) |
| `_column_order_changed` | bool | True if columns arrived in different order |

**Schema tracking file** (`bronze/{table}/_schema.json`):

```json
{
  "table_name": "orders_incremental",
  "current_version": 3,
  "baseline": {
    "columns": {"order_id": "int64", "user_id": "int64", "promo_code": "object"},
    "column_order": ["order_id", "user_id", "restaurant_id", "promo_code"]
  },
  "history": [
    {"version": 1, "event": "initial_baseline", "columns": {...}},
    {"version": 2, "event": "drift_detected", "new_columns": ["promo_code"], "removed_columns": []},
    {"version": 3, "event": "drift_detected", "new_columns": [], "removed_columns": ["legacy_field"]}
  ]
}
```

**Key design decisions:**
- Baseline grows monotonically — new columns are added permanently, removed columns stay in baseline so future missing fills get nulls
- Column order is enforced to match baseline (new columns appended at end) — ensures consistent Parquet schema across partitions
- Only source columns tracked (not `_`-prefixed metadata columns)
- Downstream consumers can query `WHERE _schema_drift_detected = true` to find batches with schema changes

---

## 4. Conclusion

### 4.1 What This Project Demonstrates

This case study implements a **production-grade Bronze layer data lake** for a food delivery platform, covering all 8 major data ingestion patterns used in real companies like Uber, DoorDash, and Swiggy:

1. **Full Load** -- Complete table replacement for slowly changing reference data
2. **Incremental Load** -- Stateful watermark-based delta extraction
3. **Change Data Capture** -- Debezium-style event log consumption
4. **Streaming** -- Kafka-ready micro-batch processing
5. **Batch Files** -- Excel + binary file ingestion with manifest tracking
6. **API Ingestion** -- HTTP API integration with fallback and health metrics
7. **Log Parsing** -- Unstructured to structured transformation
8. **Event-Driven** -- Conditional branching based on business rules

### 4.2 Architecture Decisions

| Decision | Rationale |
|----------|-----------|
| Real sources (SQLite, Excel, logs, API) | Demonstrates actual extraction patterns, not fake data |
| Separate `source/` directory | Clean separation of operational systems from data lake |
| `destination/` module for S3 | Centralized upload logic with retry -- avoids duplication |
| `middleware/` module for Kafka | Dual-mode (file/kafka) so DAGs don't change when switching |
| Parquet with Snappy compression | Industry-standard data lake format |
| Hive-style partitioning | Compatible with Spark, Hive, Trino, Athena |
| Contextual enrichment per dataset | Adds business value beyond basic metadata |
| TaskFlow API (`@dag`, `@task`) | Airflow 3.x recommended pattern |

### 4.3 Production Readiness Features

- **Idempotency**: Deterministic batch IDs from dag_id + execution_date
- **State Management**: Watermarks, offsets, and processed-file tracking
- **Data Quality**: Validation gates before every bronze write
- **Retry Logic**: Exponential backoff for S3, persistent retry queue
- **Observability**: Standard metadata columns enable lineage tracking and debugging
- **Flexibility**: Config-driven (bronze_config.yaml) -- schedules, sources, and S3 targets are configurable without code changes

### 4.4 What's Next (Silver Layer)

The Bronze layer captures raw data. The natural next step is a **Silver layer** that:

- **Merges CDC events** into current-state tables
- **Deduplicates** using `_record_hash` and `_image_hash`
- **Joins** orders with locations, weather, and campaigns
- **Filters** invalid GPS coordinates (`_is_valid_coords = false`)
- **Aggregates** server logs by endpoint category and error rate
- **Detects** late-arriving data using `_is_late_arriving` flags

### 4.5 Technology Stack

```
Orchestration:    Apache Airflow 3.0.1
Streaming:        Apache Kafka 7.6.0 (Confluent)
Storage:          Apache Parquet (Snappy)
Cloud Storage:    AWS S3 (ap-south-1)
Databases:        SQLite (source), PostgreSQL 16 (Airflow metadata)
Language:         Python 3.12
Containerization: Docker Compose
Key Libraries:    pandas, pyarrow, boto3, confluent-kafka, openpyxl, requests
```
