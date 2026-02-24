# ============================================================
# Cloud Monitoring — Dashboard & Alerts
# ============================================================
# Pub/Sub expose ses métriques nativement dans Cloud Monitoring.
# On crée un dashboard custom + des alertes pour la migration.
# ============================================================

# ── Notification Channel (email) ──

resource "google_monitoring_notification_channel" "email" {
  count = var.alert_notification_email != "" ? 1 : 0

  display_name = "Migration Alerts Email"
  type         = "email"
  project      = var.project_id

  labels = {
    email_address = var.alert_notification_email
  }

  depends_on = [google_project_service.monitoring]
}

# ── Alert: Subscription backlog too high (messages not being consumed) ──

resource "google_monitoring_alert_policy" "subscription_backlog" {
  display_name = "Migration - Pub/Sub Subscription Backlog High"
  project      = var.project_id
  combiner     = "OR"

  conditions {
    display_name = "Backlog > 1000 unacked messages"

    condition_threshold {
      filter = <<-EOT
        resource.type = "pubsub_subscription"
        AND resource.labels.subscription_id = monitoring.regex.full_match("(analytics-sub|recommendation-sub|monitoring-sub)")
        AND metric.type = "pubsub.googleapis.com/subscription/num_undelivered_messages"
      EOT

      comparison      = "COMPARISON_GT"
      threshold_value = 1000
      duration        = "300s" # 5 minutes

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MEAN"
      }

      trigger {
        count = 1
      }
    }
  }

  notification_channels = var.alert_notification_email != "" ? [google_monitoring_notification_channel.email[0].id] : []

  alert_strategy {
    auto_close = "1800s" # 30 min
  }

  documentation {
    content   = "Subscription backlog is above 1000 messages. Consumers may be down or slow. Check Cloud Run logs and consumer health."
    mime_type = "text/markdown"
  }

  depends_on = [google_project_service.monitoring]
}

# ── Alert: Dead letter topic receiving messages ──

resource "google_monitoring_alert_policy" "dead_letter_active" {
  display_name = "Migration - Dead Letter Topic Active"
  project      = var.project_id
  combiner     = "OR"

  conditions {
    display_name = "Dead letter topic receiving messages"

    condition_threshold {
      filter = <<-EOT
        resource.type = "pubsub_topic"
        AND resource.labels.topic_id = "${var.pubsub_topic_name}-dead-letter"
        AND metric.type = "pubsub.googleapis.com/topic/send_message_operation_count"
      EOT

      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "60s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_RATE"
      }

      trigger {
        count = 1
      }
    }
  }

  notification_channels = var.alert_notification_email != "" ? [google_monitoring_notification_channel.email[0].id] : []

  documentation {
    content   = "Dead letter topic is receiving messages. Some events are failing delivery after max retries. Investigate consumer errors."
    mime_type = "text/markdown"
  }

  depends_on = [google_project_service.monitoring]
}

# ── Dashboard ──

resource "google_monitoring_dashboard" "migration" {
  dashboard_json = jsonencode({
    displayName = "Kafka → Pub/Sub Migration"

    gridLayout = {
      columns = 2
      widgets = [
        # ── Row 1: Topic throughput ──
        {
          title = "Pub/Sub — Messages Published/sec"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_topic\" AND resource.labels.topic_id = \"${var.pubsub_topic_name}\" AND metric.type = \"pubsub.googleapis.com/topic/send_message_operation_count\""
                  aggregation = {
                    alignmentPeriod  = "60s"
                    perSeriesAligner = "ALIGN_RATE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Pub/Sub — Publish Latency (p50/p99)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_topic\" AND resource.labels.topic_id = \"${var.pubsub_topic_name}\" AND metric.type = \"pubsub.googleapis.com/topic/send_request_latencies\""
                  aggregation = {
                    alignmentPeriod    = "60s"
                    perSeriesAligner   = "ALIGN_PERCENTILE_99"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },

        # ── Row 2: Subscription health ──
        {
          title = "Subscriptions — Unacked Messages (Backlog)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = monitoring.regex.full_match(\"(analytics-sub|recommendation-sub|monitoring-sub)\") AND metric.type = \"pubsub.googleapis.com/subscription/num_undelivered_messages\""
                  aggregation = {
                    alignmentPeriod    = "60s"
                    perSeriesAligner   = "ALIGN_MEAN"
                    crossSeriesReducer = "REDUCE_NONE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Subscriptions — Ack Latency"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = monitoring.regex.full_match(\"(analytics-sub|recommendation-sub|monitoring-sub)\") AND metric.type = \"pubsub.googleapis.com/subscription/ack_latencies\""
                  aggregation = {
                    alignmentPeriod    = "60s"
                    perSeriesAligner   = "ALIGN_PERCENTILE_99"
                    crossSeriesReducer = "REDUCE_NONE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },

        # ── Row 3: Dead letter & oldest message ──
        {
          title = "Dead Letter — Messages Received"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_topic\" AND resource.labels.topic_id = \"${var.pubsub_topic_name}-dead-letter\" AND metric.type = \"pubsub.googleapis.com/topic/send_message_operation_count\""
                  aggregation = {
                    alignmentPeriod  = "60s"
                    perSeriesAligner = "ALIGN_RATE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        },
        {
          title = "Oldest Unacked Message Age (sec)"
          xyChart = {
            dataSets = [{
              timeSeriesQuery = {
                timeSeriesFilter = {
                  filter = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = monitoring.regex.full_match(\"(analytics-sub|recommendation-sub|monitoring-sub)\") AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
                  aggregation = {
                    alignmentPeriod    = "60s"
                    perSeriesAligner   = "ALIGN_MAX"
                    crossSeriesReducer = "REDUCE_NONE"
                  }
                }
              }
              plotType = "LINE"
            }]
          }
        }
      ]
    }
  })

  project    = var.project_id
  depends_on = [google_project_service.monitoring]
}
