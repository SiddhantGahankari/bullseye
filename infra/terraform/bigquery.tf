resource "google_bigquery_dataset" "history" {
  dataset_id = var.dataset_id
  location   = var.region
  # History is the source of truth, so destroying it must fail while it holds tables.
  delete_contents_on_destroy = false

  depends_on = [google_project_service.required]
}

# Enough to create tables and append rows in this dataset only.
resource "google_bigquery_dataset_iam_member" "flink_writes_history" {
  dataset_id = google_bigquery_dataset.history.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.flink.member
}

resource "google_bigquery_dataset_iam_member" "readers_read_history" {
  for_each = toset(var.reader_members)

  dataset_id = google_bigquery_dataset.history.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = each.value
}

# Running any query needs jobUser, which can only be granted on the project. It gives
# no access to data, which still needs the dataset roles above.
resource "google_project_iam_member" "flink_runs_jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.flink.member
}

resource "google_project_iam_member" "readers_run_jobs" {
  for_each = toset(var.reader_members)

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = each.value
}
