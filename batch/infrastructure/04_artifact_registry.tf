resource "google_artifact_registry_repository" "pipeline_components" {
  project       = var.project_id
  location      = var.region
  repository_id = var.artifact_registry_repository
  description   = "Docker images for fraud batch ML pipeline components."
  format        = "DOCKER"
  mode          = "STANDARD_REPOSITORY"

  labels = local.common_labels

  cleanup_policy_dry_run = false

  cleanup_policies {
    id     = "delete-untagged-images"
    action = "DELETE"

    condition {
      tag_state  = "UNTAGGED"
      older_than = "2592000s"
    }
  }

  cleanup_policies {
    id     = "retain-recent-versions"
    action = "KEEP"

    most_recent_versions {
      keep_count = 20
    }
  }

  depends_on = [
    google_project_service.required_apis
  ]
}