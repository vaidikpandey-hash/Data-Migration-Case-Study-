# Swish Food Delivery - Bronze Layer Data Migration Case Study

Production-grade Bronze layer data lake for the Swish food delivery platform, demonstrating all 8 major data ingestion patterns used by companies like Uber, DoorDash, and Swiggy.

## Architecture

```
 Source Systems              Orchestration              Bronze Layer             Lineage
 ─────────────              ─────────────              ─────────────            ───────
 SQLite DBs ──┐                                      ┌─► Parquet (Snappy)
 CDC Logs ────┤          ┌──────────────────┐         │   Hive-partitioned
 CSV/Kafka ───┤──────────│  Apache Airflow  │─────────┤
 Excel Files ─┤          │  9 DAGs (3.x)    │         ├─► AWS S3
 HTTP APIs ───┤          │  CeleryExecutor  │         │   dump-s3-migration
 Server Logs ─┘          └──────────────────┘         │
                                │                     └─► OpenLineage → Kafka → Marquez
                                │                         (Dataset Lineage Tracking)
                          ┌─────┴──────┐
                          │   Kafka    │
                          │  (Broker)  │
                          └────────────┘
```

## 9 Data Ingestion Patterns

| DAG | Pattern | Source | Frequency | Output |
|-----|---------|--------|-----------|--------|
| **01** | Full Snapshot | SQLite (locations) | Monthly | `bronze/locations_full_snapshot/` |
| **02** | Watermark Incremental | SQLite (orders) | Every 30 min | `bronze/orders_incremental/` |
| **03** | CDC (Change Data Capture) | JSONL event log | Every 3 hours | `bronze/order_status_cdc/` |
| **04** | Kafka Micro-Batch | CSV / Kafka GPS pings | Every 15 min | `bronze/rider_location_stream/` |
| **05** | Excel + Binary Files | Menu manifests + images | Daily | `bronze/menu_images_batch/` |
| **06** | HTTP API Ingestion | OpenWeatherMap API | Weekly | `bronze/weather_api/` |
| **07** | Excel Parsing | Campaign spreadsheets | Monthly | `bronze/brand_campaign_api/` |
| **08** | Log File Parsing | Apache access logs / Kafka | Every 15 min | `bronze/server_logs/` |
| **09** | Conditional Branching | Marketing events Excel | Monthly | `bronze/marketing_events/` |

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Orchestrator | Apache Airflow 3.x | DAG scheduling, TaskFlow API |
| Executor | CeleryExecutor + Redis | Distributed task execution |
| Message Broker | Apache Kafka (Confluent 7.6) | Streaming data + lineage events |
| Object Storage | AWS S3 | Remote data lake |
| Data Format | Parquet + Snappy | Compressed columnar storage |
| Lineage Standard | OpenLineage | Vendor-neutral lineage spec |
| Lineage Backend | Marquez | Lineage visualization + API |
| Lineage Transport | Kafka (`openlineage.events` topic) | Durable event delivery |
| Containers | Docker Compose | Local development stack |

## Data Lineage (OpenLineage + Marquez)

Every DAG run emits lineage events tracking the full data flow:

```
Source Dataset ──► extract ──► enrich_and_load ──► push_to_s3 ──► emit_lineage
                   (inlet)       (outlet: bronze)    (outlet: S3)    (OL events)
```

**Lineage transport:** Airflow → Kafka (durable buffer, 7-day retention) → Bridge Consumer → Marquez HTTP API

Access the lineage UI at `http://localhost:3000` after starting the stack.

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.12+ with [uv](https://docs.astral.sh/uv/)

### 1. Generate source data
```bash
uv run python main.py seed
```

### 2. Start the full stack
```bash
docker compose up -d
```

This starts: Airflow (UI on `:8080`), Kafka, Zookeeper, Redis, PostgreSQL, Marquez (API on `:5000`, UI on `:3000`), and the Kafka-to-Marquez bridge.

### 3. Environment variables
Create a `.env` file in the project root:
```bash
AIRFLOW_UID=50000
AIRFLOW_PROJ_DIR=.

# AWS credentials for S3 upload (optional - DAGs work without S3)
AWS_ACCESS_KEY_ID=<your-key>
AWS_SECRET_ACCESS_KEY=<your-secret>
AWS_DEFAULT_REGION=ap-south-1
```

### 4. Access the UIs
| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow | http://localhost:8080 | airflow / airflow |
| Marquez (Lineage) | http://localhost:3000 | - |
| Marquez API | http://localhost:5000 | - |
| Flower (Celery) | http://localhost:5555 | - (optional profile) |

### 5. Trigger a DAG
```bash
# Via CLI
docker exec <airflow-apiserver-container> airflow dags trigger dag_01_locations_full_load

# Or use the Airflow UI at localhost:8080
```

## Project Structure

```
├── dags/
│   ├── dag_01_locations_full_load.py    # Full snapshot pattern
│   ├── dag_02_orders_incremental.py     # Watermark delta pattern
│   ├── dag_03_order_status_cdc.py       # CDC event log pattern
│   ├── dag_04_rider_location_stream.py  # Kafka micro-batch pattern
│   ├── dag_05_menu_images_batch.py      # Excel + binary files pattern
│   ├── dag_06_weather_api.py            # HTTP API pattern
│   ├── dag_07_brand_campaign_api.py     # Excel parsing pattern
│   ├── dag_08_server_logs.py            # Log parsing pattern
│   ├── dag_09_marketing_events.py       # Conditional branching pattern
│   ├── common/
│   │   ├── bronze_utils.py              # Shared utilities (paths, metadata, watermarks)
│   │   ├── quality_checks.py            # Data validation gates
│   │   ├── schema_registry.py           # Schema drift detection
│   │   ├── lineage_datasets.py          # OpenLineage Asset definitions
│   │   └── ol_extractors.py             # Dataset lineage emitters
│   ├── destination/
│   │   └── s3_destination.py            # S3 upload with retry queue
│   └── middleware/
│       └── kafka_consumer.py            # Dual-mode Kafka consumer
├── config/
│   ├── bronze_config.yaml               # Pipeline configuration
│   ├── openlineage.yaml                 # OpenLineage transport config
│   ├── kafka_to_marquez.py              # Kafka → Marquez bridge consumer
│   └── airflow.cfg                      # Airflow configuration
├── source/                              # Generated source data (seed_sources.py)
├── bronze/                              # Output: Hive-partitioned Parquet
├── docs/
│   └── swish_bronze_layer_documentation.md  # Detailed architecture docs
├── tests/                               # Unit tests
├── docker-compose.yaml                  # Full local stack
├── Dockerfile
├── pyproject.toml
└── main.py                              # Quick-start CLI
```

## Key Features

- **Idempotent ingestion** - Deterministic batch IDs prevent duplicate records
- **State management** - Watermarks, offsets, and file tracking for resumable pipelines
- **Schema evolution** - Auto-handles new/missing columns without failing
- **Data quality gates** - Validation checks before every Bronze write
- **S3 retry queue** - Exponential backoff with persistent retry queue for failed uploads
- **Dataset lineage** - Full source → bronze → S3 tracking via OpenLineage + Marquez
- **Durable lineage transport** - Kafka-backed lineage events with 7-day retention

## Documentation

See [docs/swish_bronze_layer_documentation.md](docs/swish_bronze_layer_documentation.md) for the complete architecture documentation covering all ingestion patterns, enrichment strategies, and design decisions.
