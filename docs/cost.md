# Cost: predicting and controlling Databricks serverless spend

## How serverless jobs are billed

Serverless job compute is billed in DBUs, at the workspace's price per DBU for the serverless jobs
SKU (that price depends on cloud, region, plan and contract). There is no cluster to size, so the
bill follows how much data each task scans and shuffles, and for how long.

## The estimator (`registry-cost`)

```bash
registry-cost estimate --sizes FR=9.3GB,GB=2.6GB,IE=184MB,NO=2.8GB,EE=92MB,ES=69MB --usd-per-dbu <your price>
registry-cost estimate --landing s3://<bucket>/<prefix>/landing      # reads object sizes
registry-cost report-sql                                            # query for real costs per run and SKU
registry-lakehouse cost-reconcile --workspace-id <id> --job-id <id> # settle past runs (see below)
registry-cost calibrate history.csv > coefficients.json              # fit DBU/GB per stage
registry-cost estimate --sizes ... --coefficients coefficients.json  # calibrated prediction
```

The model is `DBU(stage, country) = fixed overhead + k_stage × input GB × format factor`.

The shipped numbers are assumptions, not measurements. `k_stage` is set deliberately high, NDJSON
gets a format factor of 1.6 against 1.0 for CSV (JSON parsing is slower; the exact ratio is a
guess), and the reported band is ×0.4-2.0 of the point estimate. After calibration the band
narrows to ×0.7-1.4, which is also a chosen width rather than a fitted interval.

After 3-5 production runs, export the result of `report-sql` together with input sizes
(`stage,input_gb,dbus` CSV) and run `calibrate`. From then on the estimate comes from the
workspace's own history. The `cost_report` task writes the same query result to `ops.cost_by_run`
after every run, so that history builds up without manual work.

## Real cost per run (`report-sql`, `cost_report`)

`registry-cost report-sql` prints the query; the `cost_report` task runs it at the end of every job
run (for the last 90 days) and overwrites `ops.cost_by_run` with the result. It reads two
Unity Catalog system tables:

* `system.billing.usage`, the billing log: one row says that this much of a SKU (a product
  Databricks charges for, such as serverless jobs compute in a region) was used in one time slot,
  usually an hour, by one workload. It covers the whole account, every workspace.
* `system.billing.list_prices`, the price list: the price of each SKU and the period it was valid.

### Parameters

| Parameter | Meaning | In the job |
|---|---|---|
| `:workspace_id` | Workspace the job lives in. Job ids are only unique within a workspace. | `{{workspace.id}}` |
| `:job_id` | The job to report on. Selecting by id, not by name, leaves out dev and personal copies. | `{{job.id}}` |
| `:days` | How far back to read, by the day the usage happened. 90 for history; a short window such as 7 is enough to follow late billing. | `--cost-days 90` |

In the Databricks SQL editor the three parameters appear as input fields when the query is pasted.

### Columns

One row per run, SKU and unit.

| Column | Meaning |
|---|---|
| `run_id` | The job run (`usage_metadata.job_run_id`). Filled for serverless jobs and job clusters. |
| `sku_name` | What was billed. A run that used two SKUs has two rows. |
| `usage_unit` | Unit of `usage_quantity`: usually `DBU`, but some products bill in other units. |
| `is_serverless` | `true`: serverless, the machines are included in the price. `false`: classic job cluster, the machines are billed by the cloud provider and are **not** in this table, so the run looks cheaper than it was. |
| `started` | Earliest billing slot of this run and SKU. |
| `usage_quantity` | Total used. All rows are summed on purpose: a billing correction adds a `RETRACTION` row (a negative copy of the wrong row) and a `RESTATEMENT` row (the corrected value), so the sum is the corrected total. |
| `list_cost_usd` | `usage_quantity` × price. The price is `pricing.effective_list.default`: the promotional price while a promotion applies, the list price otherwise (falling back to `pricing.default` if it is missing). Not included: negotiated discounts, prepaid commitments, classic cluster machines. |
| `unpriced_rows` | Billing rows that found no price. They still count in `usage_quantity`, but not in `list_cost_usd`; above 0 means the cost is too low. |
| `last_billing_update` | Latest `ingestion_date` of the run's rows. Usage arrives hours after a run (typically within 12) and corrections can arrive days later: while this date still moves, the run's cost is not final. |
| `correction_rows` | Number of `RETRACTION` / `RESTATEMENT` rows: shows which runs Databricks corrected. |

### How prices are matched

The price join matches on `sku_name`, `cloud` and `usage_unit`, and only accepts a price whose
validity period contains the whole usage slot (`price_end_time IS NULL` is the current price).
Without `cloud` and `usage_unit` one usage row can match several prices and be counted twice,
quantity included; without the time condition an expired price could be used. It is a `LEFT JOIN`:
usage without a matching price is kept and flagged in `unpriced_rows` rather than dropped.

### Freshness

The `cost_report` task runs inside the run it reports on, so that run's own usage is not billed
yet; it appears in the next run's report. Older runs are recalculated from scratch every time, which
also picks up late corrections. Which numbers are final is tracked by `cost-reconcile` (below).

### Comparing with other numbers

The account console shows list prices, so its usage figures should match `list_cost_usd`. The cloud
invoice will not: it applies negotiated discounts and commitments, and includes the machines of
classic clusters. Serverless and classic runs should not be compared on this table alone.

## Settling costs (`cost-reconcile`)

A run's cost is not known when the run ends: billing rows arrive hours later, and a correction can
arrive days later. `registry-lakehouse cost-reconcile` keeps `ops.cost_reconciled`, a table that
remembers each run's cost and says whether it is final:

1. It runs the report query for the last `--cost-days` days (45 in the job).
2. New run and SKU rows are added. A row whose billing values changed (quantity, cost,
   `last_billing_update`, corrections, unpriced rows) is updated; if it was final, it is reopened
   and `reopened_count` goes up.
3. A row becomes final (`is_final`, `finalized_at`) when no billing row has arrived for it for
   `--settle-days` days (3 in the job) and every usage row found a price. A row with
   `unpriced_rows > 0` never becomes final, because its cost is unknown.

The window is 45 days, not a week, because the job runs monthly: the `cost_reconcile` task (after
`cost_report`) settles the previous month's run, whose billing has had a month to arrive. Running
it by hand, for example a few days after a run, works the same way:

```bash
registry-lakehouse cost-reconcile --workspace-id <id> --job-id <id> --cost-days 7
```

Rows outside the window are left as they are, final or not. A correction for a run older than the
window still shows in `ops.cost_by_run` (90 days), but does not reopen the row in
`ops.cost_reconciled`.

Extra columns, next to the report's columns:

| Column | Meaning |
|---|---|
| `is_final` | No new billing for `--settle-days` days and every row priced. |
| `finalized_at` | When the row was last marked final; empty while it is open. |
| `reopened_count` | How many times a final row changed afterwards (a late correction). |
| `updated_at` | Last time the row was inserted, changed or finalised. |

## Running the queries

Running the query is not free: it needs compute (the job's own serverless compute in `cost_report`,
or a SQL warehouse in the editor, billed while it is on). It reads only billing rows, so the
cost is small next to a pipeline run.

References: [billable usage table](https://docs.databricks.com/aws/en/admin/system-tables/billing),
[pricing table](https://docs.databricks.com/aws/en/admin/system-tables/pricing),
[job costs with system tables](https://docs.databricks.com/aws/en/admin/system-tables/jobs-cost).

## What keeps the bill small

* Unchanged inputs are skipped. The downloader Lambda drops files whose SHA-256 matches the
  previous ingest, and the job starts with a change gate: on unchanged data it ends after one small
  task, and only registers with a new snapshot are reprocessed (see `docs/operations.md`).
* Silver is incremental. Companies whose `hash_diff` hasn't changed produce no writes.
* Spark never calls a geocoding API. Geocoding is an offline join, plus a free external worker.
* Each snapshot is parsed once. Serverless has no `.cache()`, so the annotated snapshot is written
  to a staging Delta table that data quality, quarantine and the MERGE all read.
* Inputs are splittable: Norway arrives as NDJSON parts, and CSV is read without `multiLine`.
* There are no Python UDFs (enforced by the linter and plan tests), so expressions stay in the
  JVM and Photon.
* The job runs with `performance_target: STANDARD`, the cost-optimised serverless mode.
* Guard rails stop runaways early: an input size limit, task timeouts and duration alerts.
* Optionally, a serverless budget policy on the job tags and caps its spend in
  `system.billing.usage`.

## Local first

Every code path runs on a laptop against the fixtures (`make test-all`). Databricks is only needed
for production volumes.
