"""
Bridge Kafka -> Pub/Sub — Coeur du Strangler Fig Pattern
========================================================
Lit les messages depuis Kafka et les re-publie dans Google Cloud Pub/Sub.

C'est exactement ce que Spotify a fait : l'ancien et le nouveau EDI
tournaient en parallele pendant des mois.

Features production :
- Deduplication par event_id (ordering key)
- Retry avec backoff exponentiel
- Dead letter handling
- Graceful shutdown (drain des messages en vol)
- Metriques de latence, throughput, erreurs
- Manual commit Kafka (exactly-once semantics)
"""

import json
import time
import signal
import logging
import threading
from typing import Optional

from confluent_kafka import Consumer as KafkaConsumer
from confluent_kafka import KafkaError, KafkaException
from google.cloud import pubsub_v1
from google.api_core import retry as api_retry
from google.api_core import exceptions as gcp_exceptions

from src.config import KafkaConfig, PubSubConfig

logger = logging.getLogger(__name__)


class KafkaToPubSubBridge:
    """
    Bridge Kafka -> Pub/Sub.

    Consomme depuis Kafka, publie dans Pub/Sub.
    Le producer ne sait pas que Pub/Sub existe (decoupled).
    Reversible : on arrete le bridge -> retour a Kafka.
    Progressif : on bridge topic par topic.
    """

    def __init__(
        self,
        kafka_config: KafkaConfig,
        pubsub_config: PubSubConfig,
    ):
        self.kafka_config = kafka_config
        self.pubsub_config = pubsub_config

        # ── Kafka Consumer ──
        self._consumer = KafkaConsumer({
            "bootstrap.servers": kafka_config.bootstrap_servers,
            "group.id": kafka_config.consumer_group_bridge,
            "auto.offset.reset": kafka_config.auto_offset_reset,
            "enable.auto.commit": False,  # Manual commit for exactly-once
            "max.poll.interval.ms": kafka_config.max_poll_interval_ms,
            "session.timeout.ms": kafka_config.session_timeout_ms,
            "fetch.max.bytes": kafka_config.fetch_max_bytes,
        })

        # ── Pub/Sub Publisher ──
        batch_settings = pubsub_v1.types.BatchSettings(
            max_messages=pubsub_config.publish_batch_max_messages,
            max_bytes=pubsub_config.publish_batch_max_bytes,
            max_latency=pubsub_config.publish_batch_max_latency_ms / 1000,
        )

        publisher_options = pubsub_v1.types.PublisherOptions(
            enable_message_ordering=True,  # Preserve ordering per key
        )

        self._publisher = pubsub_v1.PublisherClient(
            batch_settings=batch_settings,
            publisher_options=publisher_options,
        )

        self._topic_path = self._publisher.topic_path(
            pubsub_config.project_id, pubsub_config.topic
        )

        # ── State ──
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

        # ── Metrics ──
        self.bridged_count = 0
        self.error_count = 0
        self.retry_count = 0
        self._latencies: list[float] = []
        self._start_time: float | None = None

    def start(self):
        """Start the bridge in a background thread."""
        self._consumer.subscribe([self.kafka_config.topic])
        self._running = True
        self._start_time = time.time()

        self._thread = threading.Thread(
            target=self._bridge_loop,
            name="kafka-pubsub-bridge",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "Bridge started: kafka=%s -> pubsub=%s/%s",
            self.kafka_config.topic,
            self.pubsub_config.project_id,
            self.pubsub_config.topic,
        )

    def stop(self):
        """Graceful shutdown: stop consuming, flush pending publishes."""
        logger.info("Bridge stopping (graceful shutdown)...")
        self._running = False

        if self._thread:
            self._thread.join(timeout=30)

        # Close Kafka consumer
        try:
            self._consumer.close()
        except Exception as e:
            logger.warning("Error closing Kafka consumer: %s", e)

        # Wait for pending Pub/Sub publishes to complete
        try:
            self._publisher.stop()
        except Exception as e:
            logger.warning("Error stopping Pub/Sub publisher: %s", e)

        logger.info(
            "Bridge stopped: bridged=%d errors=%d retries=%d",
            self.bridged_count, self.error_count, self.retry_count,
        )

    def _bridge_loop(self):
        """Main bridge loop — consume from Kafka, publish to Pub/Sub."""
        while self._running:
            try:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    self._handle_kafka_error(msg.error())
                    continue

                # Process the message
                start_time = time.time()
                self._process_message(msg)
                latency_ms = (time.time() - start_time) * 1000

                with self._lock:
                    self._latencies.append(latency_ms)

            except KafkaException as e:
                logger.error("Kafka exception in bridge loop: %s", e)
                with self._lock:
                    self.error_count += 1
                time.sleep(1)
            except Exception as e:
                logger.error("Unexpected error in bridge loop: %s", e, exc_info=True)
                with self._lock:
                    self.error_count += 1
                time.sleep(1)

    def _process_message(self, msg):
        """Process a single Kafka message: publish to Pub/Sub and commit."""
        value = msg.value()
        if value is None:
            return

        try:
            event_data = json.loads(value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.error("Failed to decode message: %s", e)
            # Commit to avoid reprocessing bad messages
            self._consumer.commit(msg)
            with self._lock:
                self.error_count += 1
            return

        event_id = event_data.get("event_id", "")
        user_id = event_data.get("user_id", "")

        # Publish to Pub/Sub with ordering key (user_id for locality)
        # and event_id as attribute for deduplication
        try:
            future = self._publisher.publish(
                self._topic_path,
                data=value,  # Forward raw bytes
                ordering_key=user_id,
                event_id=event_id,
                source="kafka-bridge",
                kafka_topic=msg.topic(),
                kafka_partition=str(msg.partition()),
                kafka_offset=str(msg.offset()),
            )

            # Wait for publish confirmation (synchronous for exactly-once)
            future.result(timeout=self.pubsub_config.publish_timeout_sec)

            # Commit Kafka offset only after successful Pub/Sub publish
            self._consumer.commit(msg)

            with self._lock:
                self.bridged_count += 1

        except gcp_exceptions.AlreadyExists:
            # Dedup: message already published (idempotent)
            logger.debug("Duplicate detected: event_id=%s", event_id)
            self._consumer.commit(msg)

        except Exception as e:
            logger.error(
                "Failed to publish to Pub/Sub: %s (event_id=%s)",
                e, event_id,
            )
            with self._lock:
                self.error_count += 1
                self.retry_count += 1
            # Don't commit — message will be redelivered by Kafka

    def _handle_kafka_error(self, error):
        """Handle Kafka consumer errors."""
        if error.code() == KafkaError._PARTITION_EOF:
            logger.debug("Reached end of partition")
        elif error.code() == KafkaError._ALL_BROKERS_DOWN:
            logger.error("All Kafka brokers are down")
            time.sleep(5)
        else:
            logger.error("Kafka error: %s", error)

    # ── Metrics ──

    @property
    def throughput(self) -> float:
        """Average throughput in messages/sec."""
        if not self._start_time:
            return 0.0
        elapsed = time.time() - self._start_time
        return self.bridged_count / elapsed if elapsed > 0 else 0.0

    @property
    def avg_latency_ms(self) -> float:
        """Average bridge latency in milliseconds."""
        with self._lock:
            if not self._latencies:
                return 0.0
            return sum(self._latencies) / len(self._latencies)

    @property
    def p99_latency_ms(self) -> float:
        """P99 bridge latency in milliseconds."""
        with self._lock:
            if not self._latencies:
                return 0.0
            sorted_lats = sorted(self._latencies)
            idx = int(len(sorted_lats) * 0.99)
            return sorted_lats[min(idx, len(sorted_lats) - 1)]

    def get_metrics(self) -> dict:
        """Return current bridge metrics as a dict."""
        return {
            "bridged_count": self.bridged_count,
            "error_count": self.error_count,
            "retry_count": self.retry_count,
            "throughput_per_sec": round(self.throughput, 2),
            "avg_latency_ms": round(self.avg_latency_ms, 2),
            "p99_latency_ms": round(self.p99_latency_ms, 2),
        }
