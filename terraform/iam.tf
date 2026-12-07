# -----------------------------------------------------------------------------
# Runtime identity for all Airflow pods (Workload Identity, no key files).
# -----------------------------------------------------------------------------
resource "google_service_account" "airflow_sa" {
  project      = var.infra_project_id
  account_id   = "airflow-sa"
  display_name = "Airflow workloads (GKE)"
}

# Kubernetes Service Accounts (one per Airflow component) impersonate airflow_sa.
locals {
  airflow_ksas = [
    "airflow-scheduler",
    "airflow-api-server",
    "airflow-dag-processor",
    "airflow-triggerer",
  ]
}

resource "google_service_account_iam_member" "airflow_ksa_wi" {
  for_each           = toset(local.airflow_ksas)
  service_account_id = google_service_account.airflow_sa.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.infra_project_id}.svc.id.goog[airflow/${each.value}]"
}

# Least-privilege role grants for the runtime identity.
resource "google_project_iam_member" "airflow_sa_infra" {
  for_each = toset([
    "roles/artifactregistry.reader",
    "roles/cloudsql.client",
    "roles/secretmanager.secretAccessor",
    "roles/storage.admin",
    "roles/run.invoker",
  ])
  project = var.infra_project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.airflow_sa.email}"
}

resource "google_project_iam_member" "airflow_sa_analytics_bq" {
  project = var.analytics_project_id
  role    = "roles/bigquery.admin"
  member  = "serviceAccount:${google_service_account.airflow_sa.email}"
}

# -----------------------------------------------------------------------------
# CI/CD identities (impersonated by GitHub Actions via WIF — see wif.tf).
# Each matches the blast radius of one workflow.
# -----------------------------------------------------------------------------
resource "google_service_account" "dbt_ci" {
  provider     = google.analytics
  project      = var.analytics_project_id
  account_id   = "dbt-ci"
  display_name = "dbt CI (PR builds, throwaway datasets)"
}

resource "google_service_account" "dbt_cd" {
  provider     = google.analytics
  project      = var.analytics_project_id
  account_id   = "dbt-cd"
  display_name = "dbt CD (production build + image push)"
}

resource "google_service_account" "airflow_cd" {
  provider     = google.analytics
  project      = var.analytics_project_id
  account_id   = "airflow-cd"
  display_name = "Airflow image / Grafana deploy"
}

resource "google_service_account" "airflow_tf_plan" {
  provider     = google.analytics
  project      = var.analytics_project_id
  account_id   = "airflow-tf-plan"
  display_name = "Terraform plan (read-only, PRs)"
}

resource "google_service_account" "airflow_tf_apply" {
  provider     = google.analytics
  project      = var.analytics_project_id
  account_id   = "airflow-tf-apply"
  display_name = "Terraform apply (main, after approval)"
}
