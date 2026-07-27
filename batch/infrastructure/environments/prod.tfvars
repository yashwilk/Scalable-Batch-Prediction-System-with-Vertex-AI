project_id     = "YOUR_PRODUCTION_PROJECT_ID"
project_number = "YOUR_PRODUCTION_PROJECT_NUMBER"

environment = "prod"
region      = "europe-west2"
zone        = "europe-west2-a"
location    = "EU"

pipeline_bucket_name = "YOUR_PRODUCTION_PROJECT_ID-fraud-pipeline-root"
pipeline_template_bucket_name = "YOUR_PRODUCTION_PROJECT_ID-fraud-pipeline-templates"
terraform_state_bucket_name = "YOUR_PRODUCTION_PROJECT_ID-fraud-terraform-state"

notification_email = "YOUR_PRODUCTION_ALERT_EMAIL@example.com"

pipeline_schedule_cron = "TZ=Europe/London 0 2 * * *"

labels = {
  application = "fraud-batch-ml"
  managed-by  = "terraform"
  owner       = "data-science"
  criticality = "high"
}
