# ============================================================
# Outputs — Migration Kafka → Pub/Sub
# ============================================================

output "pubsub_topic_id" {
  description = "Main Pub/Sub topic ID"
  value       = google_pubsub_topic.events_stream.id
}

output "pubsub_topic_name" {
  description = "Main Pub/Sub topic name"
  value       = google_pubsub_topic.events_stream.name
}

output "dead_letter_topic_id" {
  description = "Dead letter topic ID"
  value       = google_pubsub_topic.dead_letter.id
}

output "subscription_names" {
  description = "Created subscription names"
  value       = [for sub in google_pubsub_subscription.consumer_subs : sub.name]
}

output "bridge_service_account_email" {
  description = "Bridge service account email"
  value       = google_service_account.bridge.email
}

output "consumer_service_account_email" {
  description = "Consumer service account email"
  value       = google_service_account.consumer.email
}

output "monitoring_dashboard_id" {
  description = "Cloud Monitoring dashboard ID"
  value       = google_monitoring_dashboard.migration.id
}

output "project_number" {
  description = "GCP project number"
  value       = data.google_project.current.number
}
