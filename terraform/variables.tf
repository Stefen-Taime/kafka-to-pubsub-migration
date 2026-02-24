# ============================================================
# Variables — Migration Kafka → Pub/Sub
# ============================================================

variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP region (Montréal)"
  type        = string
  default     = "northamerica-northeast1"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "prod"
}

# ── Pub/Sub ──

variable "pubsub_topic_name" {
  description = "Main Pub/Sub topic for migrated events"
  type        = string
  default     = "events-stream"
}

variable "pubsub_subscriptions" {
  description = "Subscriptions to create on the main topic"
  type = list(object({
    name                = string
    ack_deadline_sec    = number
    retention_duration  = string
    enable_exactly_once = bool
  }))
  default = [
    {
      name                = "analytics-sub"
      ack_deadline_sec    = 20
      retention_duration  = "604800s" # 7 days
      enable_exactly_once = true
    },
    {
      name                = "recommendation-sub"
      ack_deadline_sec    = 20
      retention_duration  = "604800s"
      enable_exactly_once = true
    },
    {
      name                = "monitoring-sub"
      ack_deadline_sec    = 10
      retention_duration  = "259200s" # 3 days
      enable_exactly_once = true
    }
  ]
}

variable "message_retention_duration" {
  description = "How long Pub/Sub retains messages on the topic"
  type        = string
  default     = "86400s" # 24 hours
}

# ── Dead Letter ──

variable "dead_letter_max_attempts" {
  description = "Max delivery attempts before dead-lettering"
  type        = number
  default     = 10
}

# ── Alerting ──

variable "alert_notification_email" {
  description = "Email for Cloud Monitoring alerts"
  type        = string
  default     = ""
}
