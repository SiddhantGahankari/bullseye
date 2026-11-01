resource "google_project_service" "required" {
  for_each = toset([
    "bigquery.googleapis.com",
    "bigtable.googleapis.com",
    "bigtableadmin.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iam.googleapis.com",
    "secretmanager.googleapis.com",
  ])

  service = each.value
  # Destroying this configuration must not switch APIs off for anything else.
  disable_on_destroy = false
}
