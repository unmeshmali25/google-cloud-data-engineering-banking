output "transactions_topic_id" {
  description = "Full resource ID of the transactions Pub/Sub topic"
  value       = google_pubsub_topic.transactions.id
}

output "transactions_topic_name" {
  description = "Name of the transactions Pub/Sub topic"
  value       = google_pubsub_topic.transactions.name
}

output "transactions_subscription_id" {
  description = "Full resource ID of the transactions Pub/Sub subscription"
  value       = google_pubsub_subscription.transactions_sub.id
}

output "transactions_subscription_name" {
  description = "Name of the transactions Pub/Sub subscription"
  value       = google_pubsub_subscription.transactions_sub.name
}

output "transactions_dlq_topic_id" {
  description = "Full resource ID of the transactions dead-letter Pub/Sub topic"
  value       = google_pubsub_topic.transactions_dlq.id
}

output "transactions_dlq_topic_name" {
  description = "Name of the transactions dead-letter Pub/Sub topic"
  value       = google_pubsub_topic.transactions_dlq.name
}

output "transactions_dlq_subscription_name" {
  description = "Name of the transactions dead-letter Pub/Sub subscription"
  value       = google_pubsub_subscription.transactions_dlq_sub.name
}
