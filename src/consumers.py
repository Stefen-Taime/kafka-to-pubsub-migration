"""
Consumers — Legacy (Kafka) & Cloud (Pub/Sub)
=============================================
Legacy consumers lisent depuis Kafka.
Cloud consumers lisent depuis Pub/Sub.

Pendant la migration, les deux tournent en parallele.
Le cutover se fait consumer par consumer (Strangler Fig).
"""

import json
import time
import logging
import threading
from typing import Optional

from confluent_kafka import Consumer as KafkaConsumer
from confluent_kafka import KafkaError, KafkaException
from google.cloud import pubsub_v1
from google.api_core import retry as api_retry

from src.config import KafkaConfig, PubSubConfig

logger = logging.getLogger(__name__)


# ════════════════════════════════════════════════════════════
# LEGACY CONSUMER (Kafka)
# ════════════════════════════════════════════════════════════

class LegacyConsumer:
    """
    Consumer Kafka (legacy) — sera migre vers Pub/Sub.
    Represente un service qui lit les evenements depuis Kafka.
    """

    def __init__(
        self,
        kafka_config: KafkaConfig,
        name: str,
        group: str,
    ):
        self.kafka_config = kafka_config
        self.name = name
        self.group = group

        self._consumer = KafkaConsumer({
            "bootstrap.servers": kafka_config.bootstrap_servers,
            "group.id": group,
            "auto.offset.reset": kafka_config.auto_offset_reset,
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
            "session.timeout.ms": kafka_config.session_timeout_ms,
        })

        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

        # Metrics
        self.consumed_count = 0
        self.consumed_ids: set[str] = set()
        self.error_count = 0
        self._start_time: float | None = None

    def start(self):
        """Start consuming in a background thread."""
        self._consumer.subscribe([self.kafka_config.topic])
        self._running = True
        self._start_time = time.time()

        self._thread = threading.Thread(
            target=self._consume_loop,
            name=f"legacy-{self.name}",
            daemon=True,
        )
        self._thread.start()
        logger.info("Legacy consumer started: name=%s group=%s", self.name, self.group)

    def stop(self):
        """Stop consuming and close the consumer."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=10)

        try:
            self._consumer.close()
        except Exception as e:
            logger.warning("Error closing consumer %s: %s", self.name, e)

        logger.info(
            "Legacy consumer stopped: name=%s consumed=%d errors=%d",
            self.name, self.consumed_count, self.error_count,
        )

    def _consume_loop(self):
        """Main consume loop."""
        while self._running:
            try:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(
                        "Consumer %s error: %s", self.name, msg.error()
                    )
                    with self._lock:
                        self.error_count += 1
                    continue

                value = msg.value()
                if value:
                    try:
                        event = json.loads(value.decode("utf-8"))
                        event_id = event.get("event_id", "")

                        with self._lock:
                            self.consumed_count += 1
                            self.consumed_ids.add(event_id)

                    except (json.JSONDecodeError, UnicodeDecodeError) as e:
                        logger.error("Consumer %s decode error: %s", self.name, e)
                        with self._lock:
                            self.error_count += 1

            except KafkaException as e:
                logger.error("Consumer %s Kafka error: %s", self.name, e)
                with self._lock:
                    self.error_count += 1
                time.sleep(1)
            except Exception as e:
                logger.error("Consumer %s error: %s", self.name, e, exc_info=True)
                with self._lock:
                    self.error_count += 1
                time.sleep(1)

    @property
    def throughput(self) -> float:
        """Average throughput in messages/sec."""
        if not self._start_time:
            return 0.0
        elapsed = time.time() - self._start_time
        return self.consumed_count / elapsed if elapsed > 0 else 0.0

    def get_metrics(self) -> dict:
        return {
            "name": self.name,
            "source": "kafka",
            "consumed_count": self.consumed_count,
            "error_count": self.error_count,
            "throughput_per_sec": round(self.throughput, 2),
            "unique_events": len(self.consumed_ids),
        }


# ════════════════════════════════════════════════════════════
# CLOUD CONSUMER (Pub/Sub)
# ════════════════════════════════════════════════════════════

class CloudConsumer:
    """
    Consumer Pub/Sub (cloud) — le futur apres migration.
    Utilise le StreamingPull pour un debit optimal.
    """

    def __init__(
        self,
        pubsub_config: PubSubConfig,
        subscription_name: str,
        name: str,
    ):
        self.pubsub_config = pubsub_config
        self.subscription_name = subscription_name
        self.name = name

        self._subscriber = pubsub_v1.SubscriberClient()
        self._subscription_path = self._subscriber.subscription_path(
            pubsub_config.project_id, subscription_name
        )

        self._streaming_pull_future = None
        self._lock = threading.Lock()

        # Metrics
        self.consumed_count = 0
        self.consumed_ids: set[str] = set()
        self.error_count = 0
        self._start_time: float | None = None

    def start(self):
        """Start consuming from Pub/Sub using streaming pull."""
        self._start_time = time.time()

        flow_control = pubsub_v1.types.FlowControl(
            max_messages=self.pubsub_config.flow_control_max_messages,
        )

        self._streaming_pull_future = self._subscriber.subscribe(
            self._subscription_path,
            callback=self._message_callback,
            flow_control=flow_control,
        )

        logger.info(
            "Cloud consumer started: name=%s subscription=%s",
            self.name, self.subscription_name,
        )

    def stop(self):
        """Stop consuming from Pub/Sub."""
        if self._streaming_pull_future:
            self._streaming_pull_future.cancel()
            try:
                self._streaming_pull_future.result(timeout=10)
            except Exception:
                pass  # Expected on cancel

        try:
            self._subscriber.close()
        except Exception as e:
            logger.warning("Error closing subscriber %s: %s", self.name, e)

        logger.info(
            "Cloud consumer stopped: name=%s consumed=%d errors=%d",
            self.name, self.consumed_count, self.error_count,
        )

    def _message_callback(self, message: pubsub_v1.subscriber.message.Message):
        """Callback for each received Pub/Sub message."""
        try:
            event_data = json.loads(message.data.decode("utf-8"))
            event_id = event_data.get("event_id", "")

            with self._lock:
                self.consumed_count += 1
                self.consumed_ids.add(event_id)

            # Acknowledge the message
            message.ack()

        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.error("Cloud consumer %s decode error: %s", self.name, e)
            # Nack to retry later (will go to dead letter after max attempts)
            message.nack()
            with self._lock:
                self.error_count += 1
        except Exception as e:
            logger.error("Cloud consumer %s error: %s", self.name, e, exc_info=True)
            message.nack()
            with self._lock:
                self.error_count += 1

    @property
    def throughput(self) -> float:
        """Average throughput in messages/sec."""
        if not self._start_time:
            return 0.0
        elapsed = time.time() - self._start_time
        return self.consumed_count / elapsed if elapsed > 0 else 0.0

    def get_metrics(self) -> dict:
        return {
            "name": self.name,
            "source": "pubsub",
            "subscription": self.subscription_name,
            "consumed_count": self.consumed_count,
            "error_count": self.error_count,
            "throughput_per_sec": round(self.throughput, 2),
            "unique_events": len(self.consumed_ids),
        }
