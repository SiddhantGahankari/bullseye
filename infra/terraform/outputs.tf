output "service_accounts" {
  description = "The account each service should run as."
  value = {
    ingestion = google_service_account.ingestion.email
    flink     = google_service_account.flink.email
    serving   = google_service_account.serving.email
  }
}

output "bigquery_dataset" {
  description = "The value for BIGQUERY_DATASET."
  value       = google_bigquery_dataset.history.dataset_id
}
