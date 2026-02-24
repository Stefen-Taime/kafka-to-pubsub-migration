"""
Cloud Monitoring — Custom Metrics
=================================
Envoie des metriques custom vers Google Cloud Monitoring.

Metriques natives Pub/Sub (automatiques, pas besoin de code) :
  - pubsub.googleapis.com/topic/send_message_operation_count
  - pubsub.googleapis.com/subscription/num_undelivered_messages
  - pubsub.googleapis.com/subscription/oldest_unacked_message_age

Metriques custom (ce module) :
  - custom.googleapis.com/migration/bridge_latency_ms
  - custom.googleapis.com/migration/bridge_throughput
  - custom.googleapis.com/migration/parity_ratio
  - custom.googleapis.com/migration/phase
"""

import time
import logging
import threading
from typing import Optional

from google.cloud import monitoring_v3
from google.api import metric_pb2
from google.api import label_pb2
from google.protobuf import timestamp_pb2
from google.api_core import exceptions as gcp_exceptions

from src.config import PubSubConfig

logger = logging.getLogger(__name__)

# Metric type prefix
METRIC_PREFIX = "custom.googleapis.com/migration"


class MigrationMonitor:
    """
    Envoie des metriques custom vers Cloud Monitoring.
    Tourne en background et collecte periodiquement.
    """

    def __init__(self, pubsub_config: PubSubConfig):
        self.project_id = pubsub_config.project_id
        self.project_name = f"projects/{self.project_id}"

        self._client = monitoring_v3.MetricServiceClient()
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._metrics_callback = None
        self._interval_sec = 30  # Cloud Monitoring minimum: 10s

        # Track created descriptors
        self._descriptors_created = False

    def set_metrics_callback(self, callback):
        """
        Set a callback that returns current metrics dict.
        Called periodically to collect metrics.

        Expected dict format:
        {
            "bridge_latency_ms": float,
            "bridge_throughput": float,
            "parity_ratio": float,
            "phase": int,
            "bridge_errors": int,
        }
        """
        self._metrics_callback = callback

    def start(self):
        """Start the monitoring loop."""
        self._ensure_descriptors()
        self._running = True
        self._thread = threading.Thread(
            target=self._monitoring_loop,
            name="cloud-monitoring",
            daemon=True,
        )
        self._thread.start()
        logger.info("Cloud Monitoring started (interval=%ds)", self._interval_sec)

    def stop(self):
        """Stop the monitoring loop."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=10)
        logger.info("Cloud Monitoring stopped")

    def _ensure_descriptors(self):
        """Create custom metric descriptors if they don't exist."""
        if self._descriptors_created:
            return

        descriptors = [
            {
                "type": f"{METRIC_PREFIX}/bridge_latency_ms",
                "description": "Bridge Kafka->PubSub latency in milliseconds",
                "metric_kind": metric_pb2.MetricDescriptor.MetricKind.GAUGE,
                "value_type": metric_pb2.MetricDescriptor.ValueType.DOUBLE,
                "unit": "ms",
            },
            {
                "type": f"{METRIC_PREFIX}/bridge_throughput",
                "description": "Bridge throughput in messages per second",
                "metric_kind": metric_pb2.MetricDescriptor.MetricKind.GAUGE,
                "value_type": metric_pb2.MetricDescriptor.ValueType.DOUBLE,
                "unit": "1/s",
            },
            {
                "type": f"{METRIC_PREFIX}/parity_ratio",
                "description": "Ratio of PubSub messages to Kafka messages (target: 1.0)",
                "metric_kind": metric_pb2.MetricDescriptor.MetricKind.GAUGE,
                "value_type": metric_pb2.MetricDescriptor.ValueType.DOUBLE,
                "unit": "1",
            },
            {
                "type": f"{METRIC_PREFIX}/phase",
                "description": "Current migration phase (1-5)",
                "metric_kind": metric_pb2.MetricDescriptor.MetricKind.GAUGE,
                "value_type": metric_pb2.MetricDescriptor.ValueType.INT64,
                "unit": "1",
            },
            {
                "type": f"{METRIC_PREFIX}/bridge_errors",
                "description": "Total bridge error count",
                "metric_kind": metric_pb2.MetricDescriptor.MetricKind.GAUGE,
                "value_type": metric_pb2.MetricDescriptor.ValueType.INT64,
                "unit": "1",
            },
        ]

        for desc_info in descriptors:
            try:
                descriptor = metric_pb2.MetricDescriptor(
                    type=desc_info["type"],
                    description=desc_info["description"],
                    metric_kind=desc_info["metric_kind"],
                    value_type=desc_info["value_type"],
                    unit=desc_info["unit"],
                    display_name=desc_info["type"].split("/")[-1],
                )

                self._client.create_metric_descriptor(
                    name=self.project_name,
                    metric_descriptor=descriptor,
                )
                logger.debug("Created metric descriptor: %s", desc_info["type"])

            except gcp_exceptions.AlreadyExists:
                logger.debug("Metric descriptor already exists: %s", desc_info["type"])
            except Exception as e:
                logger.warning("Failed to create metric descriptor %s: %s", desc_info["type"], e)

        self._descriptors_created = True

    def _monitoring_loop(self):
        """Periodically collect and send metrics."""
        while self._running:
            try:
                if self._metrics_callback:
                    metrics = self._metrics_callback()
                    self._send_metrics(metrics)
            except Exception as e:
                logger.error("Error sending metrics: %s", e, exc_info=True)

            # Sleep in small increments for responsive shutdown
            for _ in range(self._interval_sec * 10):
                if not self._running:
                    break
                time.sleep(0.1)

    def _send_metrics(self, metrics: dict):
        """Send a batch of metrics to Cloud Monitoring."""
        now = time.time()
        interval = monitoring_v3.TimeInterval(
            end_time=timestamp_pb2.Timestamp(
                seconds=int(now), nanos=int((now % 1) * 1e9)
            )
        )

        time_series_list = []

        metric_mappings = {
            "bridge_latency_ms": ("DOUBLE", lambda v: v),
            "bridge_throughput": ("DOUBLE", lambda v: v),
            "parity_ratio": ("DOUBLE", lambda v: v),
            "phase": ("INT64", lambda v: int(v)),
            "bridge_errors": ("INT64", lambda v: int(v)),
        }

        for metric_name, (value_type, converter) in metric_mappings.items():
            if metric_name not in metrics:
                continue

            value = converter(metrics[metric_name])

            if value_type == "DOUBLE":
                typed_value = monitoring_v3.TypedValue(double_value=float(value))
            else:
                typed_value = monitoring_v3.TypedValue(int64_value=int(value))

            point = monitoring_v3.Point(
                interval=interval,
                value=typed_value,
            )

            series = monitoring_v3.TimeSeries(
                metric={"type": f"{METRIC_PREFIX}/{metric_name}"},
                resource={"type": "global", "labels": {"project_id": self.project_id}},
                points=[point],
            )
            time_series_list.append(series)

        if time_series_list:
            try:
                self._client.create_time_series(
                    request={
                        "name": self.project_name,
                        "time_series": time_series_list,
                    }
                )
                logger.debug("Sent %d metrics to Cloud Monitoring", len(time_series_list))
            except Exception as e:
                logger.warning("Failed to send metrics: %s", e)

    # ── One-shot metric sends (for phase transitions) ──

    def report_phase_change(self, phase: int):
        """Report a phase change immediately."""
        try:
            self._send_metrics({"phase": phase})
            logger.info("Reported phase change to Cloud Monitoring: phase=%d", phase)
        except Exception as e:
            logger.warning("Failed to report phase change: %s", e)

    def report_parity(self, ratio: float):
        """Report parity ratio immediately."""
        try:
            self._send_metrics({"parity_ratio": ratio})
            logger.info("Reported parity to Cloud Monitoring: %.2f%%", ratio * 100)
        except Exception as e:
            logger.warning("Failed to report parity: %s", e)
