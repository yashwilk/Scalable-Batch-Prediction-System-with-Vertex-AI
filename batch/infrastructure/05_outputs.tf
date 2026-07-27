output "pipeline_service_account" {
  value = google_service_account.pipeline_sa.email
}

output "scheduler_service_account" {
  value = google_service_account.scheduler_sa.email
}

output "pipeline_bucket" {
  value = google_storage_bucket.pipeline_bucket.url
}

output "model_bucket" {
  value = google_storage_bucket.model_bucket.url
}

output "fraud_alert_topic" {
  value = google_pubsub_topic.fraud_alerts.name
}
