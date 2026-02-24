"""
Configuration centralisee — Migration Kafka -> Pub/Sub
======================================================
Toutes les variables d'environnement au meme endroit.
En prod, ces valeurs viennent de l'env (Docker, Cloud Run, etc.).
"""

import os
from dataclasses import dataclass, field


@dataclass
class KafkaConfig:
    """Configuration du broker Kafka local."""
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_TOPIC", "events.stream")
    )
    consumer_group_bridge: str = field(
        default_factory=lambda: os.getenv("KAFKA_BRIDGE_GROUP", "bridge-group")
    )
    consumer_group_analytics: str = "analytics-group"
    consumer_group_recommendation: str = "recommendation-group"
    consumer_group_monitoring: str = "monitoring-group"

    # Consumer tuning
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False  # Manual commit for exactly-once
    max_poll_interval_ms: int = 300000
    session_timeout_ms: int = 30000
    fetch_max_bytes: int = 1048576  # 1MB


@dataclass
class PubSubConfig:
    """Configuration Google Cloud Pub/Sub."""
    project_id: str = field(
        default_factory=lambda: os.getenv("GCP_PROJECT_ID", "")
    )
    topic: str = field(
        default_factory=lambda: os.getenv("PUBSUB_TOPIC", "events-stream")
    )
    credentials_path: str = field(
        default_factory=lambda: os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "")
    )

    # Subscriptions
    analytics_subscription: str = "analytics-sub"
    recommendation_subscription: str = "recommendation-sub"
    monitoring_subscription: str = "monitoring-sub"

    # Publisher tuning
    publish_batch_max_messages: int = 100
    publish_batch_max_bytes: int = 1048576  # 1MB
    publish_batch_max_latency_ms: float = 10  # 10ms max batching delay
    publish_retry_deadline_sec: float = 60.0
    publish_timeout_sec: float = 60.0

    # Subscriber tuning
    max_messages_per_pull: int = 100
    ack_deadline_sec: int = 20
    flow_control_max_messages: int = 1000


@dataclass
class ProducerConfig:
    """Configuration du producer d'events."""
    rate_per_sec: float = field(
        default_factory=lambda: float(os.getenv("PRODUCER_RATE_PER_SEC", "50"))
    )
    apps: list = field(default_factory=lambda: [
        "Receiptify", "EmojiMot", "HitClash", "Afflo", "Oniro", "Vibe"
    ])
    event_types: list = field(default_factory=lambda: [
        "app_open", "screen_view", "button_click", "purchase", "share"
    ])


@dataclass
class MigrationConfig:
    """Configuration globale de la migration."""
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    pubsub: PubSubConfig = field(default_factory=PubSubConfig)
    producer: ProducerConfig = field(default_factory=ProducerConfig)

    # Phase durations (seconds) — how long each phase runs
    phase_1_duration: int = field(
        default_factory=lambda: int(os.getenv("PHASE_1_DURATION", "30"))
    )
    phase_2_duration: int = field(
        default_factory=lambda: int(os.getenv("PHASE_2_DURATION", "30"))
    )
    phase_3_duration: int = field(
        default_factory=lambda: int(os.getenv("PHASE_3_DURATION", "30"))
    )
    phase_4_duration: int = field(
        default_factory=lambda: int(os.getenv("PHASE_4_DURATION", "30"))
    )
    phase_5_duration: int = field(
        default_factory=lambda: int(os.getenv("PHASE_5_DURATION", "30"))
    )

    # Parity threshold to proceed from phase 3 to 4
    parity_threshold: float = field(
        default_factory=lambda: float(os.getenv("PARITY_THRESHOLD", "0.90"))
    )

    # Logging
    log_level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO")
    )

    def validate(self):
        """Validate configuration before starting migration."""
        errors = []

        if not self.pubsub.project_id:
            errors.append("GCP_PROJECT_ID is required")

        if not self.pubsub.credentials_path and not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
            errors.append(
                "GOOGLE_APPLICATION_CREDENTIALS must be set "
                "(path to service account JSON)"
            )

        if not self.kafka.bootstrap_servers:
            errors.append("KAFKA_BOOTSTRAP_SERVERS is required")

        if errors:
            raise ValueError(
                "Configuration errors:\n" + "\n".join(f"  - {e}" for e in errors)
            )


def load_config() -> MigrationConfig:
    """Load and validate configuration from environment variables."""
    config = MigrationConfig()
    config.validate()
    return config
