# Airflow metadata database. Private IP only — no public internet access.
resource "google_sql_database_instance" "airflow_metadata" {
  name             = "airflow-metadata-db"
  project          = var.infra_project_id
  region           = var.region
  database_version = "POSTGRES_16"

  settings {
    tier              = "db-f1-micro"
    availability_type = "ZONAL"
    disk_size         = 10
    disk_type         = "PD_SSD"

    ip_configuration {
      ipv4_enabled    = false
      private_network = "projects/${var.infra_project_id}/global/networks/default"
    }

    backup_configuration {
      enabled = true
    }
  }

  deletion_protection = true
}

resource "google_sql_database" "airflow" {
  name     = "airflow"
  project  = var.infra_project_id
  instance = google_sql_database_instance.airflow_metadata.name
}
