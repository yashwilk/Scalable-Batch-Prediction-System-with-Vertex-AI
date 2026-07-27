variable "project_id" {
  description = "Google Cloud project ID"
  type        = string
}

variable "region" {
  description = "Primary Google Cloud region"
  type        = string
  default     = "europe-west2"
}

variable "bq_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "europe-west2"
}

variable "pipeline_bucket_name" {
  description = "Bucket for Vertex AI pipeline artifacts"
  type        = string
}

variable "model_bucket_name" {
  description = "Bucket for trained model artifacts"
  type        = string
}
