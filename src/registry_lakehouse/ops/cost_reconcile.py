"""Settle the real cost of past runs: ``registry-lakehouse cost-reconcile``.

Billing rows arrive hours after a run, and corrections (RETRACTION / RESTATEMENT rows) can arrive
days later, so a cost read once is not final. Each reconcile re-reads the last ``days`` days of
billing with the report query, upserts the result into ``ops.cost_reconciled`` (one row per run,
SKU and unit) and marks a row final once no billing row has arrived for it for ``settle_days``.
A final row that changes later (a late correction) is updated and reopened, never left wrong.

See docs/cost.md, "Settling costs".
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

from registry_lakehouse.ops.cost import report_sql

log = logging.getLogger(__name__)

RECONCILED_COLUMNS = """
  run_id STRING NOT NULL,
  sku_name STRING NOT NULL,
  usage_unit STRING NOT NULL,
  is_serverless BOOLEAN,
  started TIMESTAMP,
  usage_quantity DOUBLE,
  list_cost_usd DOUBLE,
  unpriced_rows BIGINT,
  last_billing_update DATE,
  correction_rows BIGINT,
  is_final BOOLEAN NOT NULL,
  finalized_at TIMESTAMP,
  reopened_count INT NOT NULL,
  updated_at TIMESTAMP NOT NULL
"""

# Values that come from billing; a change in any of them means the run's cost moved.
_BILLING_VALUES = ("is_serverless", "started", "usage_quantity", "list_cost_usd", "unpriced_rows",
                   "last_billing_update", "correction_rows")


@dataclass(frozen=True)
class ReconcileResult:
    new: int
    changed: int
    reopened: int
    finalized: int


def reconcile_costs(spark, target: str, workspace_id: str, job_id: str, days: int, settle_days: int,
                    as_of: date | None = None, usage_table: str = "system.billing.usage",
                    prices_table: str = "system.billing.list_prices") -> ReconcileResult:
    """Upsert the last ``days`` days of cost into ``target`` and finalise settled rows."""
    from registry_lakehouse.spark import create_table_if_missing

    as_of_text = (as_of or date.today()).isoformat()
    create_table_if_missing(
        spark, target, RECONCILED_COLUMNS,
        comment="Settled cost per job run and SKU (registry-lakehouse cost-reconcile). See docs/cost.md.",
    )
    recent = spark.sql(report_sql(usage_table, prices_table),
                       args={"workspace_id": workspace_id, "job_id": job_id, "days": days})
    recent = recent.where("run_id IS NOT NULL")  # always filled for job usage; a NULL key could never match
    recent.createOrReplaceTempView("_cost_recent")

    key = "t.run_id = s.run_id AND t.sku_name = s.sku_name AND t.usage_unit = s.usage_unit"
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in _BILLING_VALUES)
    counts = spark.sql(f"""
        SELECT
          COUNT_IF(t.run_id IS NULL)                         AS new,
          COUNT_IF(t.run_id IS NOT NULL AND ({changed}))     AS changed,
          COUNT_IF(t.run_id IS NOT NULL AND ({changed}) AND t.is_final) AS reopened
        FROM _cost_recent s LEFT JOIN {target} t ON {key}
    """).first()

    assignments = ", ".join(f"{c} = s.{c}" for c in _BILLING_VALUES)
    columns = ", ".join(("run_id", "sku_name", "usage_unit", *_BILLING_VALUES))
    values = ", ".join(f"s.{c}" for c in ("run_id", "sku_name", "usage_unit", *_BILLING_VALUES))
    spark.sql(f"""
        MERGE INTO {target} t
        USING _cost_recent s
        ON {key}
        WHEN MATCHED AND ({changed}) THEN UPDATE SET
          {assignments},
          reopened_count = t.reopened_count + CASE WHEN t.is_final THEN 1 ELSE 0 END,
          is_final = false,
          finalized_at = NULL,
          updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT ({columns}, is_final, finalized_at, reopened_count, updated_at)
          VALUES ({values}, false, NULL, 0, current_timestamp())
    """)

    # Final: nothing new from billing for settle_days, and every row found a price.
    settled = ("NOT is_final AND unpriced_rows = 0 "
               "AND last_billing_update <= date_sub(CAST(:as_of AS DATE), :settle_days)")
    finalized = spark.sql(f"SELECT COUNT(*) AS n FROM {target} WHERE {settled}",
                          args={"as_of": as_of_text, "settle_days": settle_days}).first().n
    spark.sql(f"UPDATE {target} SET is_final = true, finalized_at = current_timestamp(), "
              f"updated_at = current_timestamp() WHERE {settled}",
              args={"as_of": as_of_text, "settle_days": settle_days})

    result = ReconcileResult(counts.new, counts.changed, counts.reopened, finalized)
    log.info("cost reconcile (%s days, settled after %s): %s", days, settle_days, result)
    return result
