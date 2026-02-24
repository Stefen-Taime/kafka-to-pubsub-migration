# ============================================================
# Pub/Sub — Topics & Subscriptions
# ============================================================
# Pattern Spotify : le bridge pousse les events Kafka ici.
# Chaque consumer a sa propre subscription.
# Dead Letter Topic pour les messages en échec.
# ============================================================

# ── Main Topic ──

resource "google_pubsub_topic" "events_stream" {
  name    = var.pubsub_topic_name
  project = var.project_id

  message_retention_duration = var.message_retention_duration

  labels = {
    environment = var.environment
    component   = "migration"
    pattern     = "strangler-fig"
  }

  depends_on = [google_project_service.pubsub]
}

# ── Dead Letter Topic ──

resource "google_pubsub_topic" "dead_letter" {
  name    = "${var.pubsub_topic_name}-dead-letter"
  project = var.project_id

  message_retention_duration = "604800s" # 7 days

  labels = {
    environment = var.environment
    component   = "migration"
    type        = "dead-letter"
  }

  depends_on = [google_project_service.pubsub]
}

resource "google_pubsub_subscription" "dead_letter_sub" {
  name    = "${var.pubsub_topic_name}-dead-letter-sub"
  topic   = google_pubsub_topic.dead_letter.id
  project = var.project_id

  ack_deadline_seconds       = 30
  message_retention_duration = "604800s"

  labels = {
    environment = var.environment
    type        = "dead-letter"
  }
}

# ── Consumer Subscriptions ──

resource "google_pubsub_subscription" "consumer_subs" {
  for_each = { for sub in var.pubsub_subscriptions : sub.name => sub }

  name    = each.value.name
  topic   = google_pubsub_topic.events_stream.id
  project = var.project_id

  ack_deadline_seconds       = each.value.ack_deadline_sec
  message_retention_duration = each.value.retention_duration

  enable_exactly_once_delivery = each.value.enable_exactly_once

  # Dead letter policy : after N failures, send to dead letter topic
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dead_letter.id
    max_delivery_attempts = var.dead_letter_max_attempts
  }

  # Retry policy with exponential backoff
  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  # Expiration : never expire (prod subscription)
  expiration_policy {
    ttl = ""
  }

  labels = {
    environment = var.environment
    component   = "migration"
    consumer    = each.key
  }
}
