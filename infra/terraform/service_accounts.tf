# One account per service, so a leak in one exposes only what that service needs.
# Deliberately no google_service_account_key: a downloaded key is a long-lived secret.
# Services get credentials from where they run, or by impersonation on a laptop.

resource "google_service_account" "ingestion" {
  account_id   = "bullseye-ingestion"
  display_name = "Bullseye ingestion: reads the Alpaca credentials"
  depends_on   = [google_project_service.required]
}

resource "google_service_account" "flink" {
  account_id   = "bullseye-flink"
  display_name = "Bullseye Flink job: writes history and online features"
  depends_on   = [google_project_service.required]
}

resource "google_service_account" "serving" {
  account_id   = "bullseye-serving"
  display_name = "Bullseye serving API: reads online features"
  depends_on   = [google_project_service.required]
}
