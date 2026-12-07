# -----------------------------------------------------------------------------
# Workload Identity Federation: GitHub Actions → GCP, with no key files.
# A shared OIDC pool, restricted to this org's two repositories, and one
# impersonation binding per CI identity scoped to the repo that may assume it.
# -----------------------------------------------------------------------------
resource "google_iam_workload_identity_pool" "github" {
  provider                  = google-beta.analytics
  project                   = var.analytics_project_id
  workload_identity_pool_id = "github-actions"
  display_name              = "GitHub Actions"
}

resource "google_iam_workload_identity_pool_provider" "github_oidc" {
  provider                           = google-beta.analytics
  project                            = var.analytics_project_id
  workload_identity_pool_id          = google_iam_workload_identity_pool.github.workload_identity_pool_id
  workload_identity_pool_provider_id = "github-oidc"
  display_name                       = "GitHub OIDC"

  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.repository" = "assertion.repository"
    "attribute.ref"        = "assertion.ref"
  }

  # Only tokens issued to this org's two repos can use the pool at all.
  attribute_condition = join(" || ", [
    "assertion.repository == '${var.github_org}/${var.dbt_repo}'",
    "assertion.repository == '${var.github_org}/${var.airflow_repo}'",
  ])

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

locals {
  wif_member_prefix = "principalSet://iam.googleapis.com/projects/${var.analytics_project_number}/locations/global/workloadIdentityPools/${google_iam_workload_identity_pool.github.workload_identity_pool_id}/attribute.repository"

  # Which repo may impersonate which identity.
  dbt_repo_identities = {
    dbt_ci = google_service_account.dbt_ci.name
    dbt_cd = google_service_account.dbt_cd.name
  }
  airflow_repo_identities = {
    airflow_cd       = google_service_account.airflow_cd.name
    airflow_tf_plan  = google_service_account.airflow_tf_plan.name
    airflow_tf_apply = google_service_account.airflow_tf_apply.name
  }
}

resource "google_service_account_iam_member" "dbt_repo_wif" {
  provider           = google.analytics
  for_each           = local.dbt_repo_identities
  service_account_id = each.value
  role               = "roles/iam.workloadIdentityUser"
  member             = "${local.wif_member_prefix}/${var.github_org}/${var.dbt_repo}"
}

resource "google_service_account_iam_member" "airflow_repo_wif" {
  provider           = google.analytics
  for_each           = local.airflow_repo_identities
  service_account_id = each.value
  role               = "roles/iam.workloadIdentityUser"
  member             = "${local.wif_member_prefix}/${var.github_org}/${var.airflow_repo}"
}
