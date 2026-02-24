#!/usr/bin/env python3
"""
Migration Kafka -> Pub/Sub — Entrypoint
========================================
Pattern Spotify (Strangler Fig) — Version Production

Usage:
    # Via Docker (recommended)
    docker compose up --build

    # Local (requires Kafka running + GCP credentials)
    export GCP_PROJECT_ID=your-project
    export GOOGLE_APPLICATION_CREDENTIALS=./credentials.json
    python run_migration.py
"""

import sys
import logging

from src.config import load_config
from src.orchestrator import MigrationOrchestrator


def setup_logging(level: str = "INFO"):
    """Configure structured logging for production."""
    log_format = (
        "%(asctime)s | %(levelname)-8s | %(name)-25s | %(message)s"
    )
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format=log_format,
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(sys.stdout)],
    )

    # Reduce noise from third-party libraries
    logging.getLogger("confluent_kafka").setLevel(logging.WARNING)
    logging.getLogger("google").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("grpc").setLevel(logging.WARNING)


def main():
    """Main entrypoint."""
    try:
        # Load and validate config from environment
        config = load_config()
        setup_logging(config.log_level)

        logger = logging.getLogger(__name__)
        logger.info("Configuration loaded successfully")
        logger.info("  GCP Project  : %s", config.pubsub.project_id)
        logger.info("  Kafka        : %s", config.kafka.bootstrap_servers)
        logger.info("  Kafka Topic  : %s", config.kafka.topic)
        logger.info("  Pub/Sub Topic: %s", config.pubsub.topic)
        logger.info("  Producer Rate: %.0f events/sec", config.producer.rate_per_sec)

        # Run migration
        orchestrator = MigrationOrchestrator(config)
        orchestrator.run()

        logger.info("Migration completed successfully")
        sys.exit(0)

    except ValueError as e:
        print(f"\nConfiguration error:\n{e}", file=sys.stderr)
        print("\nSee .env.example for required environment variables.", file=sys.stderr)
        sys.exit(1)

    except KeyboardInterrupt:
        print("\nInterrupted by user", file=sys.stderr)
        sys.exit(130)

    except Exception as e:
        logging.getLogger(__name__).error("Fatal error: %s", e, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
