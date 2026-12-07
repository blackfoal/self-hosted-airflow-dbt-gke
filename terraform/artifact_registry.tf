# Holds the Airflow image and the dbt runner image.
resource "google_artifact_registry_repository" "airflow_images" {
  provider      = google
  project       = var.infra_project_id
  location      = var.region
  repository_id = "airflow-images"
  format        = "DOCKER"
  description   = "Airflow and dbt-project container images"
}
