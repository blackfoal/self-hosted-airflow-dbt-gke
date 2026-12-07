variable "infra_project_id" {
  type        = string
  description = "GCP project for infrastructure (GKE, Cloud SQL, GCS, Artifact Registry)."
}

variable "analytics_project_id" {
  type        = string
  description = "GCP project that holds the BigQuery datasets and the WIF pool."
}

variable "analytics_project_number" {
  type        = string
  description = "Numeric project number of the analytics project (used in WIF principalSet members)."
}

variable "region" {
  type        = string
  description = "GCP region for regional resources."
  default     = "europe-west3"
}

variable "zone" {
  type        = string
  description = "GCP zone for the zonal GKE cluster."
  default     = "europe-west3-a"
}

variable "airflow_domain" {
  type        = string
  description = "Public hostname for the Airflow UI, e.g. airflow.example.com."
}

variable "github_org" {
  type        = string
  description = "GitHub organization that owns the two repositories."
}

variable "dbt_repo" {
  type        = string
  description = "Name of the dbt/models repository (without the org prefix)."
  default     = "dbt-bigquery"
}

variable "airflow_repo" {
  type        = string
  description = "Name of the Airflow/infrastructure repository (without the org prefix)."
  default     = "data-airflow"
}
