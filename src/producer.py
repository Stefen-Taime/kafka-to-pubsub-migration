"""
Event Producer — Kafka (systeme legacy)
========================================
Produit des evenements vers Kafka, simulant le trafic d'applications.
En production : les SDKs client envoient les events au Receiver Service.

Utilise confluent-kafka pour la production reelle.
"""

import json
import time
import uuid
import random
import signal
import logging
import threading
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict

from confluent_kafka import Producer as KafkaProducer
from confluent_kafka import KafkaError

from src.config import KafkaConfig, ProducerConfig

logger = logging.getLogger(__name__)


# ── Event Model ──

@dataclass
class StreamEvent:
    """
    Evenement de streaming.
    Chaque event a un UUID pour la deduplication (pattern Spotify EDI).
    """
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_type: str = "app_event"
    user_id: str = ""
    app: str = ""
    payload: dict = field(default_factory=dict)
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


# ── Producer ──

class EventProducer:
    """
    Produit des events vers un topic Kafka a un debit configurable.
    Thread-safe, graceful shutdown via stop().
    """

    def __init__(self, kafka_config: KafkaConfig, producer_config: ProducerConfig):
        self.kafka_config = kafka_config
        self.producer_config = producer_config

        self._producer = KafkaProducer({
            "bootstrap.servers": kafka_config.bootstrap_servers,
            "client.id": "migration-producer",
            "acks": "all",  # Strongest durability guarantee
            "retries": 5,
            "retry.backoff.ms": 100,
            "linger.ms": 5,  # Small batching for throughput
            "batch.size": 16384,
            "compression.type": "lz4",
            "enable.idempotence": True,  # Exactly-once on producer side
        })

        self._running = False
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

        # Metrics
        self.produced_count = 0
        self.error_count = 0
        self._start_time: float | None = None

    def start(self):
        """Start producing events in a background thread."""
        self._running = True
        self._start_time = time.time()
        self._thread = threading.Thread(
            target=self._produce_loop,
            name="event-producer",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "Producer started: topic=%s rate=%.1f/sec",
            self.kafka_config.topic,
            self.producer_config.rate_per_sec,
        )

    def stop(self):
        """Stop producing and flush remaining messages."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=10)

        # Flush any remaining messages in the buffer
        remaining = self._producer.flush(timeout=10)
        if remaining > 0:
            logger.warning("Producer flush: %d messages still in queue", remaining)

        logger.info(
            "Producer stopped: produced=%d errors=%d",
            self.produced_count, self.error_count,
        )

    def _delivery_callback(self, err, msg):
        """Called once per message to indicate delivery result."""
        if err:
            logger.error("Delivery failed: %s", err)
            with self._lock:
                self.error_count += 1
        else:
            with self._lock:
                self.produced_count += 1

    def _produce_loop(self):
        """Main produce loop — runs in background thread."""
        interval = 1.0 / self.producer_config.rate_per_sec
        topic = self.kafka_config.topic

        while self._running:
            try:
                event = StreamEvent(
                    event_type=random.choice(self.producer_config.event_types),
                    user_id=f"user_{random.randint(1, 1000)}",
                    app=random.choice(self.producer_config.apps),
                    payload={"screen": f"screen_{random.randint(1, 20)}"},
                )

                self._producer.produce(
                    topic=topic,
                    key=event.user_id.encode("utf-8"),
                    value=event.to_json().encode("utf-8"),
                    headers=[("event_id", event.event_id.encode("utf-8"))],
                    callback=self._delivery_callback,
                )

                # Trigger delivery callbacks
                self._producer.poll(0)

                time.sleep(interval)

            except BufferError:
                logger.warning("Producer buffer full, waiting...")
                self._producer.poll(1)
            except Exception as e:
                logger.error("Producer error: %s", e, exc_info=True)
                time.sleep(1)

    @property
    def throughput(self) -> float:
        """Current average throughput in events/sec."""
        if not self._start_time:
            return 0.0
        elapsed = time.time() - self._start_time
        return self.produced_count / elapsed if elapsed > 0 else 0.0
