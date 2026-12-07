# OAuth client for Identity-Aware Proxy in front of the Airflow UI.
# The OAuth brand (consent screen) is created once out of band and set to
# org-internal, so only approved accounts can even attempt login.
resource "google_iap_client" "airflow" {
  display_name = "Airflow IAP Client"
  brand        = "projects/${var.infra_project_id}/brands/<OAUTH_BRAND_ID>"
}

# Grant UI access per user with:
#   roles/iap.httpsResourceAccessor on the backend service.
# Example (kept out of Terraform so access changes don't need an apply):
#   gcloud iap web add-iam-policy-binding \
#     --resource-type=backend-services \
#     --member="user:someone@example.com" \
#     --role="roles/iap.httpsResourceAccessor" \
#     --project=<INFRA_PROJECT>
