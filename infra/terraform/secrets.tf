# Only the empty secrets are defined here. Values are added by hand with
# `gcloud secrets versions add`, because anything Terraform sets is stored in plain
# text in its state file. So there is deliberately no secret version resource.

resource "google_secret_manager_secret" "alpaca" {
  # Must match ALPACA_SECRET_IDS in config/secrets.py.
  for_each = toset(["alpaca-api-key", "alpaca-api-secret"])

  secret_id = each.value

  replication {
    auto {}
  }

  depends_on = [google_project_service.required]
}

# Granted on each secret, not the project, so ingestion can read only these two.
resource "google_secret_manager_secret_iam_member" "ingestion_reads_alpaca" {
  for_each = google_secret_manager_secret.alpaca

  secret_id = each.value.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.ingestion.member
}
