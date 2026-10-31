locals {
  # Empty until var.create_bigtable_instance is on, which also leaves out the grants.
  bigtable_instances = var.create_bigtable_instance ? toset(["bullseye-online"]) : toset([])

  bigtable_grants = {
    for grant in setproduct(local.bigtable_instances, concat(
      ["flink|roles/bigtable.user", "serving|roles/bigtable.reader"],
      [for member in var.reader_members : "${member}|roles/bigtable.reader"],
    )) : "${grant[0]}|${grant[1]}" => {
      instance = grant[0]
      who      = split("|", grant[1])[0]
      role     = split("|", grant[1])[1]
    }
  }

  bigtable_service_members = {
    flink   = google_service_account.flink.member
    serving = google_service_account.serving.member
  }

  # Must match FEATURES_FAMILY and METADATA_FAMILY in storage/bigtable_rows.py.
  bigtable_gc_families = {
    for pair in setproduct(local.bigtable_instances, ["f", "m"]) :
    "${pair[0]}|${pair[1]}" => { instance = pair[0], family = pair[1] }
  }
}

resource "google_bigtable_instance" "online" {
  for_each = local.bigtable_instances

  name                = each.value
  deletion_protection = true

  cluster {
    cluster_id   = "${each.value}-c1"
    zone         = var.zone
    num_nodes    = 1
    storage_type = "SSD"
  }

  depends_on = [google_project_service.required]
}

# Created here because the services' roles can read and write rows but not make tables.
resource "google_bigtable_table" "online_features" {
  for_each = local.bigtable_instances

  name                = "online_features"
  instance_name       = google_bigtable_instance.online[each.value].name
  deletion_protection = "PROTECTED"

  column_family {
    family = "f"
  }

  column_family {
    family = "m"
  }
}

# Only the newest values are served. History lives in BigQuery, so old cells can go.
resource "google_bigtable_gc_policy" "keep_recent" {
  for_each = local.bigtable_gc_families

  instance_name   = google_bigtable_instance.online[each.value.instance].name
  table           = google_bigtable_table.online_features[each.value.instance].name
  column_family   = each.value.family
  deletion_policy = "ABANDON"

  max_version {
    number = 3
  }
}

resource "google_bigtable_instance_iam_member" "online_access" {
  for_each = local.bigtable_grants

  instance = google_bigtable_instance.online[each.value.instance].name
  role     = each.value.role
  # A key from the literal list above names a service; anything else is a person.
  member = lookup(local.bigtable_service_members, each.value.who, each.value.who)
}
