# Unity Catalog with Terraform

The catalog, the volumes and the access rights of the lakehouse. `terraform plan` shows any difference
between this folder and the workspace, such as a right that was given by hand.

| Managed here | Managed elsewhere |
|---|---|
| Catalog, `files` schema, two volumes | Storage credential, external locations, billing tables: `../setup.sql` |
| Rights of the job, the owner and the readers | `bronze`, `silver`, `gold`, `ops` schemas: created by the job |

The reasons are in [ADR 0005](../../../docs/adr/0005-terraform-for-unity-catalog.md).

## Use it

You need Terraform 1.11 or later, AWS access to a bucket for the state, and the steps of `../setup.sql`
that create the storage credential and the external locations.

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
terraform init -backend-config="bucket=<state-bucket>" -backend-config="region=<region>"
cp example.auto.tfvars.dist my.auto.tfvars     # then fill it in; git ignores it
terraform plan
```

Read the plan before `terraform apply`. A catalog can never be deleted by this configuration.

## If the objects already exist

Import them first, so that Terraform does not try to create them again:

```bash
C=registry_dev
terraform import databricks_catalog.registry $C
terraform import databricks_schema.files $C.files
terraform import databricks_volume.landing $C.files.landing
terraform import databricks_volume.site_data $C.files.site_data
```

Then run `terraform plan`. It must not *replace* or *destroy* anything. Rights do not need an import:
giving a right that exists changes nothing.

## Test it

```bash
terraform init -backend=false && terraform test
```

The tests need no workspace. They check that only the job can write, and that readers see gold only.
