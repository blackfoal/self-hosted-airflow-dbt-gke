# Remote state in GCS. Create the bucket once, out of band, then
#   terraform init -backend-config="bucket=<YOUR_TF_STATE_BUCKET>"
terraform {
  backend "gcs" {
    prefix = "data-airflow"
  }
}
