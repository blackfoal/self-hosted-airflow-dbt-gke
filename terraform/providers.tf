terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 6.0"
    }
  }
}

provider "google" {
  project = var.infra_project_id
  region  = var.region
}

# Second alias for resources that live in the analytics project (WIF pool, the
# service accounts GitHub Actions impersonates).
provider "google" {
  alias   = "analytics"
  project = var.analytics_project_id
  region  = var.region
}

provider "google-beta" {
  alias   = "analytics"
  project = var.analytics_project_id
  region  = var.region
}
