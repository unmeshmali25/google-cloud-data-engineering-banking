# Pub/Sub topics & subscriptions for real-time financial transaction events.

terraform {
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

data "google_project" "current" {
  project_id = var.project_id
}

resource "google_pubsub_topic" "transactions" {
  name                       = "${var.name_prefix}-transactions"
  project                    = var.project_id
  message_retention_duration = "86400s"
  labels                     = var.labels
}

resource "google_pubsub_topic" "transactions_dlq" {
  name                       = "${var.name_prefix}-transactions-dlq"
  project                    = var.project_id
  message_retention_duration = "604800s"
  labels                     = var.labels
}

resource "google_pubsub_subscription" "transactions_sub" {
  name                       = "${var.name_prefix}-transactions-sub"
  project                    = var.project_id
  topic                      = google_pubsub_topic.transactions.id
  ack_deadline_seconds       = var.ack_deadline_seconds
  message_retention_duration = "604800s"
  retain_acked_messages      = false
  labels                     = var.labels

  expiration_policy {
    ttl = ""
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.transactions_dlq.id
    max_delivery_attempts = var.max_delivery_attempts
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
}

resource "google_pubsub_subscription" "transactions_dlq_sub" {
  name                       = "${var.name_prefix}-transactions-dlq-sub"
  project                    = var.project_id
  topic                      = google_pubsub_topic.transactions_dlq.id
  ack_deadline_seconds       = var.ack_deadline_seconds
  message_retention_duration = "604800s"
  labels                     = var.labels

  expiration_policy {
    ttl = ""
  }
}

# Required by Pub/Sub to forward undeliverable messages to the dead-letter topic.
resource "google_pubsub_topic_iam_member" "dlq_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.transactions_dlq.name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "dlq_subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.transactions_sub.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}
