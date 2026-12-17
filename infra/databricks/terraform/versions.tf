terraform {
  required_version = ">= 1.11"
  required_providers {
    databricks = { source = "databricks/databricks", version = "~> 1.147" }
  }
  # The bucket is given at `terraform init`, so its name stays out of this public repository.
  backend "s3" {
    key          = "unity-catalog/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}

# Uses your own sign-in: `databricks auth login --host <workspace>`.
provider "databricks" {}
