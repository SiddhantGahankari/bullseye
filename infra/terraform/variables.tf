variable "project_id" {
  description = "Google Cloud project that holds everything here."
  type        = string
}

variable "region" {
  description = "Region for the BigQuery dataset and the Bigtable cluster."
  type        = string
  default     = "asia-south1"
}

variable "zone" {
  description = "Zone for the Bigtable cluster. Must be in var.region."
  type        = string
  default     = "asia-south1-a"
}

variable "dataset_id" {
  description = "BigQuery dataset for history. Services read it as BIGQUERY_DATASET."
  type        = string
  default     = "bullseye"
}

variable "create_bigtable_instance" {
  description = "Create the Bigtable instance. It bills per node-hour once created, so it stays off until MOD-ONLINE-BT needs it."
  type        = bool
  default     = false
}

variable "admin_members" {
  description = "People or groups who administer the data and secrets, as user:... or group:..."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for member in var.admin_members : can(regex("^(user|group):", member))])
    error_message = "admin_members must be user: or group: entries. Services get their own accounts."
  }
}

variable "reader_members" {
  description = "People or groups who only read data, as user:... or group:..."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for member in var.reader_members : can(regex("^(user|group):", member))])
    error_message = "reader_members must be user: or group: entries. Services get their own accounts."
  }

  validation {
    condition     = length(setintersection(toset(var.admin_members), toset(var.reader_members))) == 0
    error_message = "A member must be an admin or a reader, not both, so that user and admin access stay split (NFR-IAM)."
  }
}
