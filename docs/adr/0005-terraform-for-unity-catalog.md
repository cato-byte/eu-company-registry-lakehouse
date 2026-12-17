# ADR 0005: Terraform for the catalog and its rights, bundles for the job

**Status:** accepted, to be applied to the dev catalog first

## Context

The catalog, the volumes and the access rights were created by running `infra/databricks/setup.sql` by
hand. Nobody notices if a right is added later in the interface, and a second environment means doing the
same steps again.

Three tools can create these objects:

| | Shows differences | Remembers what it created | Fits |
|---|---|---|---|
| SQL script | no | no | first setup |
| Databricks bundle | yes | yes | what changes with the code: jobs, monitors |
| Terraform | yes | yes | what outlives the code: catalogs, volumes, rights |

## Decision

1. **Terraform** manages the catalog, the `files` schema, the volumes and the rights on them.
2. **The bundle** keeps the job and the monitors. They are deployed at each merge.
3. **A person runs Terraform**, not CI. These objects change a few times a year, and a mistake can remove
   access to the data. CI only checks the format and runs the tests.
4. **SQL** keeps the storage credential and the external locations: the whole workspace shares them, and
   their creation needs a step in AWS in between.
5. **The job** still creates its own schemas, so it owns them and needs no right on other data.

The state is in S3, with a lock, because the bucket and its backups already exist.

## Consequences

* A difference between the code and the workspace is visible with one command.
* Rights have tests: only the job writes, and readers see gold only.
* There are two infrastructure tools on the Databricks side. The rule to choose: if it must survive when the
  job is deleted, it belongs in Terraform.
* Existing objects must be imported before the first `apply`.
