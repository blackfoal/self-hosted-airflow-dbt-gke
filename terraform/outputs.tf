output "cluster_name" {
  value = google_container_cluster.airflow.name
}

output "airflow_static_ip" {
  value       = google_compute_global_address.airflow_web.address
  description = "Point the DNS A record for var.airflow_domain at this IP."
}

output "airflow_service_account" {
  value = google_service_account.airflow_sa.email
}

output "artifact_registry" {
  value = "${var.region}-docker.pkg.dev/${var.infra_project_id}/${google_artifact_registry_repository.airflow_images.repository_id}"
}
