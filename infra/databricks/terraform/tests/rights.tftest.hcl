# Who can do what, checked without a workspace: `terraform test`.

mock_provider "databricks" {}

variables {
  lakehouse_url        = "s3://example-bucket/company_records/lakehouse"
  site_data_url        = "s3://example-site/projects/registry/data"
  service_principal_id = "00000000-0000-0000-0000-000000000000"
  owner_email          = "owner@example.com"
}

run "only_the_job_writes" {
  command = plan

  assert {
    condition     = contains(databricks_grant.job_files.privileges, "WRITE_VOLUME")
    error_message = "The job must write the website files."
  }
  assert {
    condition = length(setintersection(databricks_grant.owner.privileges, [
      "MODIFY", "WRITE_VOLUME", "CREATE_SCHEMA", "CREATE_TABLE", "ALL_PRIVILEGES", "MANAGE",
    ])) == 0
    error_message = "A person must not change production data by hand."
  }
}

run "nobody_else_reads_by_default" {
  command = plan
  assert {
    condition     = length(databricks_grant.readers_gold) == 0
    error_message = "Readers must be chosen, not given by default."
  }
}

run "readers_see_gold_only" {
  command = plan
  variables {
    readers_group = "registry-readers"
  }
  assert {
    condition     = databricks_grant.readers_catalog[0].privileges == toset(["USE_CATALOG"])
    error_message = "A right to read on the catalog would open bronze and silver, which have personal data."
  }
  assert {
    condition     = databricks_grant.readers_gold[0].schema == "registry_dev.gold"
    error_message = "Readers must see the gold schema only."
  }
}

run "a_whole_bucket_is_refused" {
  command = plan
  variables {
    lakehouse_url = "s3://example-bucket"
  }
  expect_failures = [var.lakehouse_url]
}
