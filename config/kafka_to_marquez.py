"""
Kafka-to-Marquez Bridge Consumer.

Reads OpenLineage events from Kafka topic and forwards them
to Marquez HTTP API. This ensures:
  - Airflow only talks to Kafka (durable, buffered)
  - Marquez receives events via its native HTTP API
  - If Marquez is down, Kafka retains events (7-day retention)
  - On restart, this consumer picks up from last committed offset
"""

import json
import logging
import os
import time

import requests
from confluent_kafka import Consumer, KafkaError, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("kafka-to-marquez")

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "openlineage.events")
KAFKA_GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "marquez-consumer")
MARQUEZ_URL = os.environ.get("MARQUEZ_URL", "http://marquez:5000")
MARQUEZ_ENDPOINT = f"{MARQUEZ_URL}/api/v1/lineage"


def create_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })


def forward_to_marquez(event_json: str) -> bool:
    """POST a single OL event to Marquez. Returns True on success."""
    try:
        resp = requests.post(
            MARQUEZ_ENDPOINT,
            data=event_json,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        if resp.status_code in (200, 201):
            return True
        log.warning("Marquez returned %s: %s", resp.status_code, resp.text[:200])
        return resp.status_code < 500  # Don't retry on 4xx
    except requests.ConnectionError:
        log.warning("Marquez unreachable, will retry...")
        return False
    except requests.Timeout:
        log.warning("Marquez request timed out, will retry...")
        return False


def wait_for_marquez():
    """Block until Marquez API is reachable."""
    log.info("Waiting for Marquez at %s ...", MARQUEZ_URL)
    while True:
        try:
            resp = requests.get(f"{MARQUEZ_URL}/api/v1/namespaces", timeout=5)
            if resp.status_code == 200:
                log.info("Marquez is ready.")
                return
        except Exception:
            pass
        time.sleep(3)


def run():
    wait_for_marquez()

    consumer = create_consumer()
    consumer.subscribe([KAFKA_TOPIC])
    log.info("Subscribed to topic: %s (broker: %s)", KAFKA_TOPIC, KAFKA_BROKER)

    events_forwarded = 0
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            event_json = msg.value().decode("utf-8")

            # Retry loop for transient Marquez failures
            max_retries = 5
            for attempt in range(max_retries):
                if forward_to_marquez(event_json):
                    consumer.commit(message=msg)
                    events_forwarded += 1
                    if events_forwarded % 10 == 0:
                        log.info("Forwarded %d events to Marquez", events_forwarded)
                    break
                backoff = min(2 ** attempt, 30)
                log.info("Retry %d/%d in %ds...", attempt + 1, max_retries, backoff)
                time.sleep(backoff)
            else:
                log.error("Failed to forward event after %d retries, skipping", max_retries)
                consumer.commit(message=msg)

    except KeyboardInterrupt:
        log.info("Shutting down. Total events forwarded: %d", events_forwarded)
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
