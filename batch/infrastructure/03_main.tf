locals {
  required_services = [
    "aiplatform.googleapis.com",
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "storage.googleapis.com",
    "pubsub.googleapis.com",
    "cloudscheduler.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "artifactregistry.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com"
  ]
}

resource "google_project_service" "services" {
  for_each = toset(local.required_services)

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "pipeline_bucket" {
  name                        = var.pipeline_bucket_name
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      age = 90
    }

    action {
      type = "Delete"
    }
  }

  depends_on = [
    google_project_service.services
  ]
}

resource "google_storage_bucket" "model_bucket" {
  name                        = var.model_bucket_name
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  versioning {
    enabled = true
  }

  depends_on = [
    google_project_service.services
  ]
}

resource "google_bigquery_dataset" "commerce" {
  dataset_id                 = "commerce"
  location                   = var.bq_location
  delete_contents_on_destroy = false

  depends_on = [
    google_project_service.services
  ]
}

resource "google_bigquery_dataset" "fraud_batch" {
  dataset_id                 = "fraud_batch"
  location                   = var.bq_location
  delete_contents_on_destroy = false

  depends_on = [
    google_project_service.services
  ]
}

resource "google_pubsub_topic" "fraud_alerts" {
  name = "fraud-alerts"

  depends_on = [
    google_project_service.services
  ]
}

resource "google_pubsub_subscription" "fraud_alerts_operations" {
  name  = "fraud-alerts-operations"
  topic = google_pubsub_topic.fraud_alerts.id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }
}

resource "google_service_account" "pipeline_sa" {
  account_id   = "fraud-pipeline-sa"
  display_name = "Fraud Vertex AI Pipeline Service Account"

  depends_on = [
    google_project_service.services
  ]
}

resource "google_service_account" "scheduler_sa" {
  account_id   = "fraud-scheduler-sa"
  display_name = "Fraud Pipeline Scheduler Service Account"

  depends_on = [
    google_project_service.services
  ]
}

locals {
  pipeline_roles = [
    "roles/aiplatform.user",
    "roles/bigquery.jobUser",
    "roles/bigquery.dataEditor",
    "roles/storage.objectAdmin",
    "roles/pubsub.publisher",
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter"
  ]
}

resource "google_project_iam_member" "pipeline_roles" {
  for_each = toset(local.pipeline_roles)

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "scheduler_vertex_user" {
  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${google_service_account.scheduler_sa.email}"
}

resource "google_service_account_iam_member" "scheduler_can_use_pipeline_sa" {
  service_account_id = google_service_account.pipeline_sa.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.scheduler_sa.email}"
}

resource "google_storage_bucket_iam_member" "pipeline_bucket_access" {
  bucket = google_storage_bucket.pipeline_bucket.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_storage_bucket_iam_member" "model_bucket_access" {
  bucket = google_storage_bucket.model_bucket.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline_sa.email}"
}
