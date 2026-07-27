project_id     = "YOUR_DEV_PROJECT_ID"
project_number = "YOUR_DEV_PROJECT_NUMBER"

environment = "dev"
region      = "europe-west2"
zone        = "europe-west2-a"
location    = "EU"

pipeline_bucket_name = "YOUR_DEV_PROJECT_ID-fraud-pipeline-root"
pipeline_template_bucket_name = "YOUR_DEV_PROJECT_ID-fraud-pipeline-templates"
terraform_state_bucket_name = "YOUR_DEV_PROJECT_ID-fraud-terraform-state"

notification_email = "YOUR_EMAIL@example.com"

labels = {
  application = "fraud-batch-ml"
  managed-by  = "terraform"
  owner       = "data-science"
}
