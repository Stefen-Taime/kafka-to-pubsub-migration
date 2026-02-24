# ============================================================
# IAM — Service Accounts & Permissions
# ============================================================
# Principle of least privilege :
#   - bridge-sa : publish to Pub/Sub (writer)
#   - consumer-sa : subscribe from Pub/Sub (reader)
#   - monitoring-sa : read metrics
# ============================================================

# ── Bridge Service Account ──
# Used by the Kafka→Pub/Sub bridge running in Docker/Cloud Run

resource "google_service_account" "bridge" {
  account_id   = "migration-bridge-sa"
  display_name = "Migration Bridge (Kafka→Pub/Sub)"
  description  = "Service account for the Kafka to Pub/Sub bridge. Publishes events to Pub/Sub."
  project      = var.project_id

  depends_on = [google_project_service.iam]
}

# Bridge needs to publish to the main topic
resource "google_pubsub_topic_iam_member" "bridge_publisher" {
  topic   = google_pubsub_topic.events_stream.id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${google_service_account.bridge.email}"
  project = var.project_id
}

# ── Consumer Service Account ──
# Used by the migrated consumers reading from Pub/Sub

resource "google_service_account" "consumer" {
  account_id   = "migration-consumer-sa"
  display_name = "Migration Consumers (Pub/Sub)"
  description  = "Service account for migrated consumers. Subscribes to Pub/Sub."
  project      = var.project_id

  depends_on = [google_project_service.iam]
}

# Consumer needs to subscribe (pull) from subscriptions
resource "google_pubsub_subscription_iam_member" "consumer_subscriber" {
  for_each = google_pubsub_subscription.consumer_subs

  subscription = each.value.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.consumer.email}"
  project      = var.project_id
}

# Consumer also needs to view the subscription (for pull)
resource "google_pubsub_subscription_iam_member" "consumer_viewer" {
  for_each = google_pubsub_subscription.consumer_subs

  subscription = each.value.id
  role         = "roles/pubsub.viewer"
  member       = "serviceAccount:${google_service_account.consumer.email}"
  project      = var.project_id
}

# ── Dead Letter permissions ──
# Pub/Sub service account needs permission to publish to dead letter topic
# and to acknowledge messages from the source subscription

data "google_project" "current" {
  project_id = var.project_id
}

resource "google_pubsub_topic_iam_member" "dead_letter_publisher" {
  topic   = google_pubsub_topic.dead_letter.id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
  project = var.project_id
}

resource "google_pubsub_subscription_iam_member" "dead_letter_subscriber" {
  for_each = google_pubsub_subscription.consumer_subs

  subscription = each.value.id
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
  project      = var.project_id
}

# ── Key for bridge SA (for local Docker usage) ──
# In prod on Cloud Run, use Workload Identity instead

resource "google_service_account_key" "bridge_key" {
  service_account_id = google_service_account.bridge.name
}

resource "google_service_account_key" "consumer_key" {
  service_account_id = google_service_account.consumer.name
}
