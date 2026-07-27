project_id     = "YOUR_STAGING_PROJECT_ID"
project_number = "YOUR_STAGING_PROJECT_NUMBER"

environment = "staging"
region      = "europe-west2"
zone        = "europe-west2-a"
location    = "EU"

pipeline_bucket_name = "YOUR_STAGING_PROJECT_ID-fraud-pipeline-root"
pipeline_template_bucket_name = "YOUR_STAGING_PROJECT_ID-fraud-pipeline-templates"
terraform_state_bucket_name = "YOUR_STAGING_PROJECT_ID-fraud-terraform-state"

notification_email = "YOUR_OPERATIONS_EMAIL@example.com"

labels = {
  application = "fraud-batch-ml"
  managed-by  = "terraform"
  owner       = "data-science"
}
