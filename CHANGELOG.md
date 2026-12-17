# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). A release is published by pushing a
`v<version>` tag; see [docs/deployment.md](docs/deployment.md#releases).

## [Unreleased]

### Added

- `registry-lakehouse cost-reconcile` and a `cost_reconcile` job task: re-reads recent billing into
  `ops.cost_reconciled`, marks a run's cost final once no billing has arrived for it for 3 days,
  and reopens a final run when a late correction arrives ([#22]). See
  [docs/cost.md](docs/cost.md#settling-costs-cost-reconcile).
- The production job and its deployment folder are visible read-only to all workspace users, and
  every task carries a description shown in the job's task graph.
- CD copies the repository (code, notebooks, job definition) to the owner's Databricks workspace
  folder after each deploy, when the `DATABRICKS_OWNER_EMAIL` secret is set.
- `notebooks/`: a read-only tour of every layer, and a notebook that runs the bronze → silver →
  gold transformations step by step from the repository source, without writing anything.
- `docs/deployment.md`: how to browse the project in the Databricks UI (Git folder, job graph,
  tables, lineage); `infra/databricks/setup.sql` step 6 is no longer optional.

### Continuous integration

- CI builds the wheel, installs it into a clean virtualenv outside the checkout and smoke-tests
  the packaged data files and both console scripts; the wheel and its SHA-256 are uploaded as a
  workflow artifact ([#12]).

### Fixed

- France keeps its industries after INSEE switches to NAF 2025 in January 2027: new codes are translated
  to NACE Rev. 2, and the column that INSEE removes is optional. Codes of an unknown classification now
  fail the rule `industry_mapped_to_nace` instead of being ignored ([#37]).
- The cost report selects runs by workspace and job id instead of `job_name LIKE '%registry%'`, so
  dev and personal copies of the job are no longer counted; prices are matched on cloud and usage
  unit too, so a usage row can no longer be priced twice. `ops.cost_by_run` now has one row per run
  and SKU, with the usage unit, serverless flag, unpriced rows, last billing update and corrections
  ([#22]). Every column is explained in [docs/cost.md](docs/cost.md#real-cost-per-run-report-sql-cost_report).
- Silver no longer re-parses a register snapshot that changed no company, or only removed some:
  every merged snapshot is recorded in `ops.silver_snapshots`, which also backs the out-of-order
  guard ([#8]).

## [1.0.0] - 2026-10-22

First tagged release: the pipeline as it runs in production.

### Pipeline

- Six national company registers (France, United Kingdom, Ireland, Norway, Estonia, Navarra)
  ingested into a bronze/silver/gold lakehouse on Databricks serverless (AWS) with Delta Lake.
- Silver: explicit per-source parsing, SCD Type 2 history via `MERGE`, pseudonymised personal
  identifiers, and quarantine of malformed source lines with a 1% abort threshold ([#6]).
- Data quality: single-pass rule engine with quarantine, metrics and per-rule thresholds.
- Geocoding: tiered and free of charge (register coordinates, postcode, district, town), plus a
  daily Lambda worker on free government geocoders ([#3]).
- Gold: Kimball star schema and insight tables (operating vs registered companies, demography,
  cohort survival, fishing hubs), with a schema diff and alert before each overwrite ([#6]).
- Publish: static JSON/GeoJSON for a map site with no runtime access to AWS or Databricks.
- Delta maintenance delegated to predictive optimization; Change Data Feed on `silver.company` ([#6]).

### Operations

- One Lakeflow Job running a Python wheel on serverless, defined as a Databricks Asset Bundle.
- Change gate: unchanged inputs end the run after one small task, and only registers with a new
  snapshot are reprocessed; monthly schedule ([#4]).
- Recovery without automatic retries: a failure alerts, and the next run resumes from the stage
  that failed ([#7]).
- Timeouts, duration health rules, e-mail and webhook alerts, schema-drift detection and a volume
  anomaly guard.
- DBU/USD cost estimator with prior coefficients, and a per-run cost report from `system.billing`.

### Delivery

- CI: ruff, a PySpark anti-pattern linter, a sensitive-data scan, gitleaks, strict bundle
  validation, 220+ unit tests and an end-to-end run on synthetic fixtures.
- CD: AWS ingestion via SAM with GitHub OIDC (no stored AWS keys), and the Databricks job deployed
  by a service principal ([#1], [#2]).
- Releases: tagging `v<version>` builds the wheel, checks it against the source version, and
  publishes a GitHub release with the wheel, its SHA-256 checksum and these notes.

### Fixed

- Concurrent table creation by parallel tasks, the Navarra 2020 establishment key, and table
  history reads on serverless, all found in the first production run ([#4]).
- A missing landing folder that serverless reports lazily no longer fails bronze ([#5]).
- The GitHub OIDC trust policy matches the immutable subject claim ([#2]).

[Unreleased]: https://github.com/cato-byte/eu-company-registry-lakehouse/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/cato-byte/eu-company-registry-lakehouse/releases/tag/v1.0.0
[#1]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/1
[#2]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/2
[#3]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/3
[#4]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/4
[#5]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/5
[#6]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/6
[#7]: https://github.com/cato-byte/eu-company-registry-lakehouse/pull/7
[#8]: https://github.com/cato-byte/eu-company-registry-lakehouse/issues/8
[#12]: https://github.com/cato-byte/eu-company-registry-lakehouse/issues/12
[#22]: https://github.com/cato-byte/eu-company-registry-lakehouse/issues/22
[#37]: https://github.com/cato-byte/eu-company-registry-lakehouse/issues/37
