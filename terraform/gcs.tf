# Remote storage for Airflow task logs.
resource "google_storage_bucket" "airflow_logs" {
  name                        = "${var.infra_project_id}-airflow-logs"
  project                     = var.infra_project_id
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type = "Delete"
    }
  }
}
