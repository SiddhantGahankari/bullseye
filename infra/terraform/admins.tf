# Human administrators, kept apart from readers and from every service account.
# Scoped to the three products in use, rather than the broad roles/owner.

locals {
  admin_project_roles = [
    "roles/bigquery.admin",
    "roles/bigtable.admin",
    "roles/secretmanager.admin",
  ]

  admin_grants = {
    for grant in setproduct(var.admin_members, local.admin_project_roles) :
    "${grant[0]}|${grant[1]}" => { member = grant[0], role = grant[1] }
  }
}

resource "google_project_iam_member" "admins" {
  for_each = local.admin_grants

  project = var.project_id
  role    = each.value.role
  member  = each.value.member
}
