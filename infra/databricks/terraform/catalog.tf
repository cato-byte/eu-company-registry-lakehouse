# The catalog and the two S3 folders that the job sees as volumes.
#
# The job creates the bronze, silver, gold and ops schemas itself, as their owner. The storage credential and
# the external locations are shared by the whole workspace, so they stay in setup.sql.

resource "databricks_catalog" "registry" {
  name                           = var.catalog
  comment                        = "EU company registry lakehouse"
  storage_root                   = "${var.lakehouse_url}/managed"
  enable_predictive_optimization = "ENABLE" # Databricks compacts and cleans the tables itself

  lifecycle {
    prevent_destroy = true # deleting a catalog deletes its tables
  }
}

resource "databricks_schema" "files" {
  catalog_name = databricks_catalog.registry.name
  name         = "files"
  comment      = "Volumes for raw files and published site data"
}

resource "databricks_volume" "landing" {
  catalog_name     = databricks_catalog.registry.name
  schema_name      = databricks_schema.files.name
  name             = "landing"
  volume_type      = "EXTERNAL"
  storage_location = "${var.lakehouse_url}/landing"
  comment          = "Raw files, written by the download Lambda"
}

resource "databricks_volume" "site_data" {
  catalog_name     = databricks_catalog.registry.name
  schema_name      = databricks_schema.files.name
  name             = "site_data"
  volume_type      = "EXTERNAL"
  storage_location = var.site_data_url
  comment          = "JSON files that the website reads"
}
