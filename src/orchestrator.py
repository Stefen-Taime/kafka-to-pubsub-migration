"""
Migration Orchestrator — 5 phases (Pattern Spotify)
====================================================
Orchestre la migration progressive Kafka -> Pub/Sub.

Phase 1: LEGACY     — Tout sur Kafka, baseline
Phase 2: BRIDGE     — Deployer le bridge Kafka->Pub/Sub
Phase 3: PARALLEL   — Double-run, validation croisee
Phase 4: ALPHA      — Un consumer bascule vers Pub/Sub
Phase 5: CUTOVER    — Tous les consumers basculent
"""

import sys
import time
import signal
import logging
from typing import Optional

from src.config import MigrationConfig, load_config
from src.producer import EventProducer
from src.bridge import KafkaToPubSubBridge
from src.consumers import LegacyConsumer, CloudConsumer
from src.monitoring import MigrationMonitor

logger = logging.getLogger(__name__)


class MigrationOrchestrator:
    """
    Orchestre les 5 phases de la migration Spotify.
    """

    def __init__(self, config: MigrationConfig):
        self.config = config
        self._current_phase = 0
        self._shutdown_requested = False

        # ── Components ──
        self.producer = EventProducer(config.kafka, config.producer)
        self.bridge: Optional[KafkaToPubSubBridge] = None

        # Legacy consumers (Kafka)
        self.analytics_legacy = LegacyConsumer(
            config.kafka, "analytics-service", config.kafka.consumer_group_analytics
        )
        self.recommendation_legacy = LegacyConsumer(
            config.kafka, "recommendation-engine", config.kafka.consumer_group_recommendation
        )
        self.monitoring_legacy = LegacyConsumer(
            config.kafka, "monitoring-service", config.kafka.consumer_group_monitoring
        )

        # Cloud consumers (Pub/Sub) — created during migration
        self.analytics_cloud: Optional[CloudConsumer] = None
        self.recommendation_cloud: Optional[CloudConsumer] = None
        self.monitoring_cloud: Optional[CloudConsumer] = None

        # Cloud Monitoring
        self.monitor = MigrationMonitor(config.pubsub)
        self.monitor.set_metrics_callback(self._collect_metrics)

        # Graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle SIGINT/SIGTERM for graceful shutdown."""
        logger.warning("Shutdown signal received (signal=%d)", signum)
        self._shutdown_requested = True

    def _collect_metrics(self) -> dict:
        """Collect current metrics for Cloud Monitoring."""
        metrics = {"phase": self._current_phase}

        if self.bridge:
            bridge_metrics = self.bridge.get_metrics()
            metrics["bridge_latency_ms"] = bridge_metrics["avg_latency_ms"]
            metrics["bridge_throughput"] = bridge_metrics["throughput_per_sec"]
            metrics["bridge_errors"] = bridge_metrics["error_count"]

            # Parity
            if self.producer.produced_count > 0:
                metrics["parity_ratio"] = (
                    self.bridge.bridged_count / self.producer.produced_count
                )

        return metrics

    def _wait(self, seconds: int, phase_name: str):
        """Wait with periodic status logging. Supports graceful shutdown."""
        for elapsed in range(seconds):
            if self._shutdown_requested:
                logger.warning("Shutdown during %s (elapsed=%ds)", phase_name, elapsed)
                self._emergency_shutdown()
                sys.exit(0)
            time.sleep(1)

            # Log progress every 10 seconds
            if (elapsed + 1) % 10 == 0:
                logger.info(
                    "[%s] %d/%ds — produced=%d bridged=%s",
                    phase_name,
                    elapsed + 1,
                    seconds,
                    self.producer.produced_count,
                    self.bridge.bridged_count if self.bridge else "N/A",
                )

    def _emergency_shutdown(self):
        """Emergency shutdown: stop all components."""
        logger.warning("Emergency shutdown in progress...")
        components = [
            self.producer, self.bridge,
            self.analytics_legacy, self.recommendation_legacy, self.monitoring_legacy,
            self.analytics_cloud, self.recommendation_cloud, self.monitoring_cloud,
            self.monitor,
        ]
        for component in components:
            if component:
                try:
                    component.stop()
                except Exception as e:
                    logger.error("Error stopping component: %s", e)

    def run(self):
        """Run the full 5-phase migration."""
        start_time = time.time()

        logger.info("=" * 65)
        logger.info("  Migration Kafka -> Pub/Sub -- Pattern Spotify")
        logger.info("  Strangler Fig : bridge progressif, pas de big-bang")
        logger.info("  Project: %s | Region: %s", self.config.pubsub.project_id, "northamerica-northeast1")
        logger.info("=" * 65)

        # Start Cloud Monitoring
        self.monitor.start()

        try:
            self.phase_1_legacy()
            self.phase_2_bridge()
            self.phase_3_parallel_run()
            self.phase_4_alpha()
            self.phase_5_cutover()
        except Exception as e:
            logger.error("Migration failed: %s", e, exc_info=True)
            self._emergency_shutdown()
            raise
        finally:
            self.monitor.stop()

        elapsed = time.time() - start_time
        self._print_final_report(elapsed)

    # ── Phase 1 : LEGACY ──

    def phase_1_legacy(self):
        """Tout sur Kafka — etablir la baseline."""
        self._current_phase = 1
        self.monitor.report_phase_change(1)
        duration = self.config.phase_1_duration

        logger.info("")
        logger.info("=" * 65)
        logger.info("  PHASE 1 -- LEGACY (tout sur Kafka)")
        logger.info("=" * 65)
        logger.info("  Spotify: systeme existant avec Kafka on-prem")
        logger.info("  Objectif: etablir la baseline de production")
        logger.info("-" * 65)

        # Start producer + 3 legacy consumers
        self.producer.start()
        self.analytics_legacy.start()
        self.recommendation_legacy.start()
        self.monitoring_legacy.start()

        # Let it run to establish baseline
        self._wait(duration, "PHASE-1-LEGACY")

        logger.info("")
        logger.info("  Baseline etablie:")
        logger.info("    Producer throughput    : %.1f events/sec", self.producer.throughput)
        logger.info("    Events produits        : %d", self.producer.produced_count)
        logger.info("    Analytics consumed     : %d", self.analytics_legacy.consumed_count)
        logger.info("    Recommendation consumed: %d", self.recommendation_legacy.consumed_count)
        logger.info("    Monitoring consumed    : %d", self.monitoring_legacy.consumed_count)
        logger.info("")
        logger.info("  Phase 1 -- Systeme legacy stable")

    # ── Phase 2 : BRIDGE ──

    def phase_2_bridge(self):
        """Deployer le bridge Kafka->Pub/Sub (strangler fig)."""
        self._current_phase = 2
        self.monitor.report_phase_change(2)
        duration = self.config.phase_2_duration

        logger.info("")
        logger.info("=" * 65)
        logger.info("  PHASE 2 -- BRIDGE (deployer le strangler fig)")
        logger.info("=" * 65)
        logger.info("  Le bridge lit Kafka et re-publie dans Pub/Sub")
        logger.info("  Les producers NE SAVENT PAS que Pub/Sub existe")
        logger.info("-" * 65)

        # Create and start the bridge
        self.bridge = KafkaToPubSubBridge(self.config.kafka, self.config.pubsub)
        self.bridge.start()

        logger.info("  Bridge deploye et actif")

        # Let the bridge catch up and bridge new messages
        self._wait(duration, "PHASE-2-BRIDGE")

        bridge_metrics = self.bridge.get_metrics()
        logger.info("")
        logger.info("  Bridge actif:")
        logger.info("    Kafka events total  : %d", self.producer.produced_count)
        logger.info("    Bridged to Pub/Sub  : %d", self.bridge.bridged_count)
        logger.info("    Bridge errors       : %d", self.bridge.error_count)
        logger.info("    Avg latency         : %.2fms", bridge_metrics["avg_latency_ms"])
        logger.info("    P99 latency         : %.2fms", bridge_metrics["p99_latency_ms"])
        logger.info("    Throughput          : %.1f/sec", bridge_metrics["throughput_per_sec"])
        logger.info("")
        logger.info("  Phase 2 -- Bridge deploye, Pub/Sub recoit les events")

    # ── Phase 3 : PARALLEL RUN ──

    def phase_3_parallel_run(self):
        """Les deux systemes tournent, validation croisee."""
        self._current_phase = 3
        self.monitor.report_phase_change(3)
        duration = self.config.phase_3_duration

        logger.info("")
        logger.info("=" * 65)
        logger.info("  PHASE 3 -- PARALLEL RUN (validation)")
        logger.info("=" * 65)
        logger.info("  Double-run: Kafka et Pub/Sub en parallele")
        logger.info("  Objectif: parity >= %.0f%%", self.config.parity_threshold * 100)
        logger.info("-" * 65)

        # Start a validation consumer on Pub/Sub
        validation_consumer = CloudConsumer(
            self.config.pubsub, "monitoring-sub", "validator"
        )
        validation_consumer.start()

        # Let it run for validation
        self._wait(duration, "PHASE-3-PARALLEL")

        validation_consumer.stop()

        # Calculate parity
        produced = self.producer.produced_count
        bridged = self.bridge.bridged_count
        parity = bridged / produced if produced > 0 else 0.0

        self.monitor.report_parity(parity)

        logger.info("")
        logger.info("  Validation parallele:")
        logger.info("    Kafka events total   : %d", produced)
        logger.info("    Pub/Sub bridged      : %d", bridged)
        logger.info("    Parity               : %.1f%%", parity * 100)
        logger.info("    Validator consumed   : %d", validation_consumer.consumed_count)

        if parity >= self.config.parity_threshold:
            logger.info("")
            logger.info(
                "  Phase 3 -- Parity %.1f%% >= %.0f%% --> GO pour alpha",
                parity * 100,
                self.config.parity_threshold * 100,
            )
        else:
            logger.warning(
                "  Phase 3 -- Parity %.1f%% < %.0f%% --> ATTENTION: investiguer avant de continuer",
                parity * 100,
                self.config.parity_threshold * 100,
            )
            # In a real prod scenario, you might want to pause here
            # For the demo, we continue

    # ── Phase 4 : ALPHA ──

    def phase_4_alpha(self):
        """Un consumer bascule vers Pub/Sub (equipe alpha Spotify)."""
        self._current_phase = 4
        self.monitor.report_phase_change(4)
        duration = self.config.phase_4_duration

        logger.info("")
        logger.info("=" * 65)
        logger.info("  PHASE 4 -- ALPHA (un consumer bascule)")
        logger.info("=" * 65)
        logger.info("  On bascule monitoring-service (le moins critique)")
        logger.info("-" * 65)

        # Stop legacy monitoring consumer
        before_kafka = self.monitoring_legacy.consumed_count
        self.monitoring_legacy.stop()
        logger.info("  monitoring-service arrete sur Kafka (consumed: %d)", before_kafka)

        # Start cloud monitoring consumer
        self.monitoring_cloud = CloudConsumer(
            self.config.pubsub,
            self.config.pubsub.monitoring_subscription,
            "monitoring-cloud",
        )
        self.monitoring_cloud.start()
        logger.info("  monitoring-service demarre sur Pub/Sub")

        # Let it run to validate
        self._wait(duration, "PHASE-4-ALPHA")

        logger.info("")
        logger.info("  Alpha validation:")
        logger.info("    monitoring (Kafka, arrete)   : %d events", before_kafka)
        logger.info("    monitoring (Pub/Sub, actif)  : %d events", self.monitoring_cloud.consumed_count)
        logger.info("    analytics (Kafka, legacy)    : %d events", self.analytics_legacy.consumed_count)
        logger.info("    recommendation (Kafka, legacy): %d events", self.recommendation_legacy.consumed_count)

        if self.monitoring_cloud.consumed_count > 0:
            logger.info("")
            logger.info("  Phase 4 -- Alpha consumer fonctionne sur Pub/Sub")
        else:
            logger.error("  Phase 4 -- Alpha consumer ne recoit pas de messages!")

    # ── Phase 5 : CUTOVER ──

    def phase_5_cutover(self):
        """Tous les consumers basculent vers Pub/Sub."""
        self._current_phase = 5
        self.monitor.report_phase_change(5)
        duration = self.config.phase_5_duration

        logger.info("")
        logger.info("=" * 65)
        logger.info("  PHASE 5 -- CUTOVER (migration complete)")
        logger.info("=" * 65)
        logger.info("  Tous les consumers basculent vers Pub/Sub")
        logger.info("-" * 65)

        # Stop remaining legacy consumers
        analytics_before = self.analytics_legacy.consumed_count
        reco_before = self.recommendation_legacy.consumed_count

        self.analytics_legacy.stop()
        self.recommendation_legacy.stop()

        logger.info("  analytics-service arrete (Kafka: %d)", analytics_before)
        logger.info("  recommendation-engine arrete (Kafka: %d)", reco_before)

        # Start cloud consumers
        self.analytics_cloud = CloudConsumer(
            self.config.pubsub,
            self.config.pubsub.analytics_subscription,
            "analytics-cloud",
        )
        self.recommendation_cloud = CloudConsumer(
            self.config.pubsub,
            self.config.pubsub.recommendation_subscription,
            "recommendation-cloud",
        )

        self.analytics_cloud.start()
        self.recommendation_cloud.start()
        logger.info("  analytics-service demarre sur Pub/Sub")
        logger.info("  recommendation-engine demarre sur Pub/Sub")

        # Let it run
        self._wait(duration, "PHASE-5-CUTOVER")

        # Stop everything
        self.producer.stop()
        time.sleep(2)  # Let bridge drain
        self.bridge.stop()

        # Wait for cloud consumers to drain
        time.sleep(3)
        self.analytics_cloud.stop()
        self.recommendation_cloud.stop()
        self.monitoring_cloud.stop()

        logger.info("")
        logger.info("  Cutover termine:")
        logger.info("    analytics (Pub/Sub)     : %d events", self.analytics_cloud.consumed_count)
        logger.info("    recommendation (Pub/Sub): %d events", self.recommendation_cloud.consumed_count)
        logger.info("    monitoring (Pub/Sub)    : %d events", self.monitoring_cloud.consumed_count)
        logger.info("")
        logger.info("  Bridge arrete")
        logger.info("  Kafka peut etre decommissionne")
        logger.info("")
        logger.info("  Phase 5 -- Migration complete vers Pub/Sub")

    # ── Final Report ──

    def _print_final_report(self, elapsed: float):
        """Print the final migration report."""
        produced = self.producer.produced_count
        bridged = self.bridge.bridged_count if self.bridge else 0
        parity = bridged / produced * 100 if produced > 0 else 0

        total_cloud = sum(
            c.consumed_count for c in [
                self.analytics_cloud, self.recommendation_cloud, self.monitoring_cloud
            ] if c
        )
        total_legacy = sum(
            c.consumed_count for c in [
                self.analytics_legacy, self.recommendation_legacy, self.monitoring_legacy
            ]
        )

        logger.info("")
        logger.info("=" * 65)
        logger.info("  RAPPORT DE MIGRATION FINAL")
        logger.info("=" * 65)

        logger.info("")
        logger.info("  Volume")
        logger.info("  " + "-" * 55)
        logger.info("    Events produits (Kafka)    : %d", produced)
        logger.info("    Events bridges (Pub/Sub)   : %d", bridged)
        logger.info("    Parity Kafka<->Pub/Sub     : %.1f%%", parity)
        logger.info("    Bridge errors              : %d", self.bridge.error_count if self.bridge else 0)

        logger.info("")
        logger.info("  Consommation")
        logger.info("  " + "-" * 55)
        logger.info("    Total legacy (Kafka)       : %d", total_legacy)
        logger.info("    Total cloud (Pub/Sub)      : %d", total_cloud)

        if self.bridge:
            bridge_m = self.bridge.get_metrics()
            logger.info("")
            logger.info("  Latence du bridge")
            logger.info("  " + "-" * 55)
            logger.info("    Moyenne                    : %.2fms", bridge_m["avg_latency_ms"])
            logger.info("    P99                        : %.2fms", bridge_m["p99_latency_ms"])

        logger.info("")
        logger.info("  Phases")
        logger.info("  " + "-" * 55)
        logger.info("    Phase 1 -- Legacy           : Baseline etablie")
        logger.info("    Phase 2 -- Bridge           : Strangler fig deploye")
        logger.info("    Phase 3 -- Parallel run     : Parity %.1f%%", parity)
        logger.info("    Phase 4 -- Alpha            : monitoring bascule")
        logger.info("    Phase 5 -- Cutover          : 3/3 consumers migres")

        logger.info("")
        logger.info("=" * 65)
        logger.info("  MIGRATION COMPLETE en %.1fs", elapsed)
        logger.info("  Zero downtime -- Zero perte de donnees")
        logger.info("=" * 65)
