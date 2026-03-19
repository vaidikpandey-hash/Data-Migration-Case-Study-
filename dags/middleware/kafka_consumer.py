"""
Kafka Middleware — centralized Kafka consumer for high-frequency data streams.

Handles two data streams that are too frequent for direct S3 push:
    - rider_location_stream (DAG 04): GPS pings every 5 min
    - server_logs (DAG 08): Backend logs every 4 hours

Modes:
    - "kafka": Real Kafka consumer (requires confluent-kafka)
    - "file":  File-based simulation — reads CSV/log files as if they were Kafka topics

Usage in DAGs:
    from middleware.kafka_consumer import KafkaSource

    source = KafkaSource(topic="rider_gps")
    batch = source.consume_batch(max_records=1000)
    source.commit()  # mark as consumed
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


class KafkaSource:
    """
    Unified Kafka consumer interface.

    In 'file' mode (default), simulates Kafka by reading from local files
    with offset tracking — same API as real Kafka so DAGs don't change
    when switching to a real broker.
    """

    def __init__(self, topic: str, config: dict | None = None):
        """
        Args:
            topic: Kafka topic name. Maps to a source config key.
            config: Optional config dict. If None, loads from bronze_config.yaml.
        """
        if config is None:
            from common.bronze_utils import get_config
            config = get_config()

        self._topic = topic
        self._config = config
        self._topic_config = self._resolve_topic_config(topic)
        self._mode = self._topic_config.get("mode", "file")
        self._consumed_records: list[dict] = []
        self._consumed_files: list[str] = []
        self._new_offset: int | None = None

    def _resolve_topic_config(self, topic: str) -> dict:
        """Map topic name to config."""
        kafka_config = self._config.get("kafka", {})
        topics = kafka_config.get("topics", {})
        if topic in topics:
            return topics[topic]
        raise ValueError(
            f"Unknown Kafka topic '{topic}'. "
            f"Available: {list(topics.keys())}"
        )

    def _resolve_path(self, relative: str) -> Path:
        from common.bronze_utils import get_project_root
        return get_project_root() / relative

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def consume_batch(self, max_records: int = 10000) -> pd.DataFrame:
        """
        Consume a batch of records from the topic.
        Returns a DataFrame with the consumed records.

        In file mode:
            - CSV topics: reads unprocessed CSV files
            - Log topics: reads new lines since last offset
        """
        if self._mode == "file":
            return self._consume_file_batch(max_records)
        elif self._mode == "kafka":
            return self._consume_kafka_batch(max_records)
        else:
            raise ValueError(f"Unknown mode: {self._mode}")

    def commit(self) -> None:
        """
        Commit consumed offsets.
        Call after successfully processing the batch.

        In file mode: updates the offset/processed-files tracker.
        In kafka mode: commits consumer offsets to broker.
        """
        if self._mode == "file":
            self._commit_file_offsets()
        elif self._mode == "kafka":
            self._commit_kafka_offsets()

    def get_lag(self) -> dict:
        """
        Get consumer lag info.
        Returns dict with topic, pending items, and last consumed timestamp.
        """
        if self._mode == "file":
            return self._get_file_lag()
        return {"topic": self._topic, "lag": "unknown", "mode": self._mode}

    # ------------------------------------------------------------------
    # File-based simulation
    # ------------------------------------------------------------------
    def _consume_file_batch(self, max_records: int) -> pd.DataFrame:
        """Consume from file source (CSV directory or log file)."""
        source_type = self._topic_config.get("source_type", "csv")

        if source_type == "csv":
            return self._consume_csv_batch(max_records)
        elif source_type == "log":
            return self._consume_log_batch(max_records)
        else:
            raise ValueError(f"Unknown source_type: {source_type}")

    def _consume_csv_batch(self, max_records: int) -> pd.DataFrame:
        """Read unprocessed CSV files as a Kafka-like batch."""
        from common.bronze_utils import read_processed_files

        source_dir = self._resolve_path(self._topic_config["source_path"])
        table = self._topic_config["table"]

        processed = read_processed_files(table)
        all_files = sorted(source_dir.glob("*.csv"))
        new_files = [f for f in all_files if f.name not in processed]

        if not new_files:
            logger.info(f"[{self._topic}] No new CSV files to consume")
            return pd.DataFrame()

        dfs = []
        consumed_names = []
        total_rows = 0

        for fp in new_files:
            df = pd.read_csv(fp)
            df["_kafka_topic"] = self._topic
            df["_kafka_partition"] = 0
            df["_kafka_offset"] = list(range(total_rows, total_rows + len(df)))
            df["_source_file"] = fp.name
            dfs.append(df)
            consumed_names.append(fp.name)
            total_rows += len(df)

            if total_rows >= max_records:
                break

        combined = pd.concat(dfs, ignore_index=True)
        self._consumed_files = consumed_names
        self._consumed_records = consumed_names  # track for commit

        logger.info(
            f"[{self._topic}] Consumed {len(combined)} records "
            f"from {len(consumed_names)} files"
        )
        return combined

    def _consume_log_batch(self, max_records: int) -> pd.DataFrame:
        """Read new log lines as a Kafka-like batch."""
        from common.bronze_utils import read_offset

        log_path = self._resolve_path(self._topic_config["source_path"])
        table = self._topic_config["table"]

        last_offset = read_offset(table)
        lines = []

        with open(log_path) as f:
            for i, line in enumerate(f):
                if i < last_offset:
                    continue
                line = line.strip()
                if line:
                    lines.append({
                        "raw_line": line,
                        "_kafka_topic": self._topic,
                        "_kafka_partition": 0,
                        "_kafka_offset": last_offset + len(lines),
                    })
                if len(lines) >= max_records:
                    break

        self._new_offset = last_offset + len(lines)

        if not lines:
            logger.info(f"[{self._topic}] No new log lines to consume")
            return pd.DataFrame()

        df = pd.DataFrame(lines)
        logger.info(
            f"[{self._topic}] Consumed {len(df)} log lines "
            f"(offset {last_offset} -> {self._new_offset})"
        )
        return df

    def _commit_file_offsets(self) -> None:
        """Persist file-based offsets after successful processing."""
        source_type = self._topic_config.get("source_type", "csv")
        table = self._topic_config["table"]

        if source_type == "csv":
            from common.bronze_utils import read_processed_files, write_processed_files
            existing = read_processed_files(table)
            updated = existing | set(self._consumed_files)
            write_processed_files(table, updated)
            logger.info(
                f"[{self._topic}] Committed {len(self._consumed_files)} files "
                f"(total processed: {len(updated)})"
            )

        elif source_type == "log":
            from common.bronze_utils import write_offset
            if self._new_offset is not None:
                write_offset(table, self._new_offset)
                logger.info(f"[{self._topic}] Committed offset {self._new_offset}")

    def _get_file_lag(self) -> dict:
        """Calculate lag for file-based source."""
        source_type = self._topic_config.get("source_type", "csv")
        table = self._topic_config["table"]

        if source_type == "csv":
            from common.bronze_utils import read_processed_files
            source_dir = self._resolve_path(self._topic_config["source_path"])
            all_files = list(source_dir.glob("*.csv"))
            processed = read_processed_files(table)
            pending = len(all_files) - len(processed)
            return {
                "topic": self._topic,
                "mode": "file",
                "total_files": len(all_files),
                "processed_files": len(processed),
                "pending_files": pending,
            }

        elif source_type == "log":
            from common.bronze_utils import read_offset
            log_path = self._resolve_path(self._topic_config["source_path"])
            total_lines = sum(1 for _ in open(log_path))
            current_offset = read_offset(table)
            return {
                "topic": self._topic,
                "mode": "file",
                "total_lines": total_lines,
                "current_offset": current_offset,
                "pending_lines": total_lines - current_offset,
            }

        return {"topic": self._topic, "mode": "file", "lag": "unknown"}

    # ------------------------------------------------------------------
    # Real Kafka (placeholder — activate when broker is available)
    # ------------------------------------------------------------------
    def _consume_kafka_batch(self, max_records: int) -> pd.DataFrame:
        """
        Consume from real Kafka broker.
        Requires: pip install confluent-kafka

        To activate, set mode: "kafka" in bronze_config.yaml and configure:
            kafka:
              broker: "localhost:9092"
              topics:
                rider_gps:
                  mode: "kafka"
                  group_id: "swish_bronze_rider_gps"
        """
        try:
            from confluent_kafka import Consumer
        except ImportError:
            raise RuntimeError(
                "confluent-kafka not installed. "
                "Install with: pip install confluent-kafka"
            )

        broker = self._config.get("kafka", {}).get("broker", "localhost:9092")
        group_id = self._topic_config.get("group_id", f"swish_bronze_{self._topic}")

        consumer = Consumer({
            "bootstrap.servers": broker,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })
        consumer.subscribe([self._topic])

        records = []
        try:
            while len(records) < max_records:
                msg = consumer.poll(timeout=5.0)
                if msg is None:
                    break
                if msg.error():
                    logger.warning(f"Kafka error: {msg.error()}")
                    continue

                value = json.loads(msg.value().decode("utf-8"))
                value["_kafka_topic"] = msg.topic()
                value["_kafka_partition"] = msg.partition()
                value["_kafka_offset"] = msg.offset()
                records.append(value)
        finally:
            self._kafka_consumer = consumer  # keep for commit

        if not records:
            return pd.DataFrame()

        return pd.DataFrame(records)

    def _commit_kafka_offsets(self) -> None:
        """Commit Kafka consumer offsets."""
        if hasattr(self, "_kafka_consumer"):
            self._kafka_consumer.commit()
            self._kafka_consumer.close()
            logger.info(f"[{self._topic}] Kafka offsets committed")
