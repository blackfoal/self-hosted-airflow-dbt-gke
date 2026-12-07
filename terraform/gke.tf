resource "google_container_cluster" "airflow" {
  name     = "airflow-cluster"
  location = var.zone
  project  = var.infra_project_id

  network    = "default"
  subnetwork = "default"

  release_channel {
    channel = "STABLE"
  }

  workload_identity_config {
    workload_pool = "${var.infra_project_id}.svc.id.goog"
  }

  ip_allocation_policy {
    # VPC-native cluster (uses alias IPs)
  }

  initial_node_count = 1

  logging_config {
    enable_components = ["SYSTEM_COMPONENTS", "WORKLOADS"]
  }

  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS", "POD", "DEPLOYMENT"]
    managed_prometheus {
      enabled = true
    }
  }

  addons_config {
    gce_persistent_disk_csi_driver_config {
      enabled = true
    }
  }

  deletion_protection = true

  lifecycle {
    ignore_changes = [
      initial_node_count,
      node_config,
    ]
  }
}

resource "google_container_node_pool" "standard" {
  name     = "standard-pool"
  location = var.zone
  project  = var.infra_project_id
  cluster  = google_container_cluster.airflow.name

  initial_node_count = 1

  autoscaling {
    min_node_count = 1
    max_node_count = 3
  }

  management {
    auto_repair  = true
    auto_upgrade = true
  }

  node_config {
    machine_type    = "e2-standard-2"
    disk_size_gb    = 30
    disk_type       = "pd-standard"
    image_type      = "COS_CONTAINERD"
    service_account = google_service_account.airflow_sa.email

    oauth_scopes = [
      "https://www.googleapis.com/auth/cloud-platform",
    ]

    workload_metadata_config {
      mode = "GKE_METADATA"
    }

    shielded_instance_config {
      enable_integrity_monitoring = true
    }

    metadata = {
      disable-legacy-endpoints = "true"
    }
  }

  max_pods_per_node = 110
}
