# Who can do what. Each `databricks_grant` manages the rights of one person or group, and leaves the others.

# The job: creates its own schemas, and reads and writes the files.
resource "databricks_grant" "job_catalog" {
  catalog    = databricks_catalog.registry.name
  principal  = var.service_principal_id
  privileges = ["USE_CATALOG", "CREATE_SCHEMA"]
}

resource "databricks_grant" "job_files" {
  schema     = databricks_schema.files.id
  principal  = var.service_principal_id
  privileges = ["USE_SCHEMA", "READ_VOLUME", "WRITE_VOLUME"]
}

# The owner: looks at everything, and changes nothing. Only the job writes.
resource "databricks_grant" "owner" {
  catalog    = databricks_catalog.registry.name
  principal  = var.owner_email
  privileges = ["USE_CATALOG", "USE_SCHEMA", "SELECT", "READ_VOLUME", "BROWSE"]
}

# Readers: the published tables only. They have no names or addresses of people.
resource "databricks_grant" "readers_catalog" {
  count      = var.readers_group == null ? 0 : 1
  catalog    = databricks_catalog.registry.name
  principal  = var.readers_group
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "readers_gold" {
  count      = var.readers_group == null ? 0 : 1
  schema     = "${databricks_catalog.registry.name}.gold" # created by the first run of the job
  principal  = var.readers_group
  privileges = ["USE_SCHEMA", "SELECT"]
}
