# -----------------------------------------------------------------------------
# Static IP
# -----------------------------------------------------------------------------
resource "google_compute_global_address" "airflow_web" {
  name         = "airflow-web-ip"
  project      = var.infra_project_id
  address_type = "EXTERNAL"
  ip_version   = "IPV4"
}

# -----------------------------------------------------------------------------
# Certificate Manager (Google-managed cert, DNS-authorized)
# -----------------------------------------------------------------------------
resource "google_certificate_manager_dns_authorization" "airflow" {
  name    = "airflow-dns-auth"
  project = var.infra_project_id
  domain  = var.airflow_domain
  type    = "FIXED_RECORD"
}

resource "google_certificate_manager_certificate" "airflow" {
  name    = "airflow-cert"
  project = var.infra_project_id

  managed {
    domains            = [var.airflow_domain]
    dns_authorizations = [google_certificate_manager_dns_authorization.airflow.id]
  }
}

resource "google_certificate_manager_certificate_map" "airflow" {
  name    = "airflow-cert-map"
  project = var.infra_project_id
}

resource "google_certificate_manager_certificate_map_entry" "airflow" {
  name         = "airflow-cert-map-entry"
  project      = var.infra_project_id
  map          = google_certificate_manager_certificate_map.airflow.name
  hostname     = var.airflow_domain
  certificates = [google_certificate_manager_certificate.airflow.id]
}

# -----------------------------------------------------------------------------
# Load Balancer — HTTPS → IAP → Airflow API Server pods
# The standalone NEG is created by GKE's NEG controller via the Service
# annotation in the Helm values.
# -----------------------------------------------------------------------------
resource "google_compute_firewall" "airflow_lb_health_check" {
  name    = "airflow-allow-lb-health-check"
  project = var.infra_project_id
  network = "default"

  allow {
    protocol = "tcp"
    ports    = ["8080"]
  }

  # Google health-check source ranges.
  source_ranges           = ["35.191.0.0/16", "130.211.0.0/22"]
  target_service_accounts = [google_service_account.airflow_sa.email]
}

data "google_compute_network_endpoint_group" "airflow_api_server" {
  name    = "airflow-api-server-neg"
  zone    = var.zone
  project = var.infra_project_id
}

resource "google_compute_health_check" "airflow" {
  name    = "airflow-health-check"
  project = var.infra_project_id

  http_health_check {
    port         = 8080
    request_path = "/api/v2/monitor/health"
  }

  check_interval_sec  = 15
  timeout_sec         = 5
  healthy_threshold   = 2
  unhealthy_threshold = 3
}

resource "google_compute_backend_service" "airflow" {
  name    = "airflow-backend"
  project = var.infra_project_id

  protocol              = "HTTP"
  port_name             = "http"
  load_balancing_scheme = "EXTERNAL_MANAGED"
  timeout_sec           = 30
  health_checks         = [google_compute_health_check.airflow.id]

  backend {
    group                 = data.google_compute_network_endpoint_group.airflow_api_server.id
    balancing_mode        = "RATE"
    max_rate_per_endpoint = 100
  }

  iap {
    oauth2_client_id     = google_iap_client.airflow.client_id
    oauth2_client_secret = google_iap_client.airflow.secret
  }
}

resource "google_compute_url_map" "airflow" {
  name            = "airflow-url-map"
  project         = var.infra_project_id
  default_service = google_compute_backend_service.airflow.id
}

resource "google_compute_target_https_proxy" "airflow" {
  name            = "airflow-https-proxy"
  project         = var.infra_project_id
  url_map         = google_compute_url_map.airflow.id
  certificate_map = "//certificatemanager.googleapis.com/${google_certificate_manager_certificate_map.airflow.id}"
}

resource "google_compute_global_forwarding_rule" "airflow" {
  name                  = "airflow-https"
  project               = var.infra_project_id
  ip_address            = google_compute_global_address.airflow_web.address
  ip_protocol           = "TCP"
  port_range            = "443"
  load_balancing_scheme = "EXTERNAL_MANAGED"
  target                = google_compute_target_https_proxy.airflow.id
}
