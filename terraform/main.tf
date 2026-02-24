# ============================================================
# Terraform — Migration Kafka → Pub/Sub (Pattern Spotify)
# ============================================================
# Infrastructure GCP pour la migration progressive
# Région : northamerica-northeast1 (Montréal)
# ============================================================

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }

  # En prod, utiliser un backend remote (GCS)
  # backend "gcs" {
  #   bucket = "your-terraform-state-bucket"
  #   prefix = "migration-kafka-pubsub"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ── Enable required APIs ──

resource "google_project_service" "pubsub" {
  service            = "pubsub.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "monitoring" {
  service            = "monitoring.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "cloudrun" {
  service            = "run.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "iam" {
  service            = "iam.googleapis.com"
  disable_on_destroy = false
}
