"""Single entrypoint for every pipeline task (Databricks python_wheel_task or local).

    registry-lakehouse detect-changes             # anything new since the last run? (job gate)
    registry-lakehouse bronze  --country FR
    registry-lakehouse silver  --country FR
    registry-lakehouse reference
    registry-lakehouse geo
    registry-lakehouse gold
    registry-lakehouse publish [--samples]
    registry-lakehouse cost-report --workspace-id W --job-id J [--cost-days 90]
                                                   # real cost per run and SKU from system tables (Databricks only)
    registry-lakehouse cost-reconcile --workspace-id W --job-id J [--cost-days 45] [--settle-days 3]
                                                   # settle past runs' cost in ops.cost_reconciled (Databricks only)
    registry-lakehouse all     [--samples]        # whole pipeline, e.g. locally on fixtures

Every task fails loudly (non-zero exit), so Databricks job notifications fire. Non-fatal findings
go through ops.alerts.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import date

from registry_lakehouse.config import Settings, settings_from_env
from registry_lakehouse.contracts import COUNTRY_CODES
from registry_lakehouse.ops.alerts import notify
from registry_lakehouse.ops.cost import DEFAULT_RECONCILE_DAYS, DEFAULT_REPORT_DAYS, DEFAULT_SETTLE_DAYS

log = logging.getLogger("registry_lakehouse")


def _settings(args: argparse.Namespace) -> Settings:
    s = settings_from_env()
    return s.with_overrides(
        landing_root=args.landing_root.rstrip("/") if args.landing_root else None,
        catalog=args.catalog,
        publish_root=args.publish_root,
        snapshot_date=date.fromisoformat(args.snapshot_date) if args.snapshot_date else None,
        run_id=args.run_id,
    )


def run_bronze(spark, settings: Settings, countries: list[str]) -> None:
    from registry_lakehouse.bronze.load import load_bronze

    for cc in countries:
        res = load_bronze(spark, settings, cc)
        if res.drift.has_drift:
            notify("WARN", f"schema drift in {cc} (non-breaking)", res.drift.summary())
        if res.corrupt_rows:
            notify("WARN", f"{res.corrupt_rows:,} malformed lines in {cc} bronze",
                   "Kept in _corrupt_record and excluded from silver.")


def run_silver(spark, settings: Settings, countries: list[str]) -> None:
    from registry_lakehouse.silver.build import build_silver

    for cc in countries:
        for res in build_silver(spark, settings, cc):
            if res.quarantined:
                notify("INFO", f"{res.quarantined:,} rows quarantined for {cc} {res.snapshot_date}")


def run_reference(spark, settings: Settings) -> None:
    from registry_lakehouse.geo.reference import load_references

    log.info("reference rows: %s", load_references(spark, settings))


def run_geo(spark, settings: Settings, batch: int) -> None:
    from registry_lakehouse.geo.geocode import build_locations

    build_locations(spark, settings, request_batch_size=batch)


def run_gold(spark, settings: Settings) -> None:
    from registry_lakehouse.gold.build import build_gold

    build_gold(spark, settings)


def run_publish(spark, settings: Settings, samples: bool) -> None:
    from registry_lakehouse.publish.static_export import publish

    publish(spark, settings, include_samples=samples)


def run_detect(spark, settings: Settings):
    from registry_lakehouse.ops.detect import detect_changes, publish_task_values

    changes = detect_changes(spark, settings)
    publish_task_values(changes)
    return changes


def run_cost_report(spark, settings: Settings, workspace_id: str, job_id: str, days: int) -> None:
    from registry_lakehouse.ops.cost import REPORT_SQL
    from registry_lakehouse.spark import ensure_schema

    try:
        report = spark.sql(REPORT_SQL, args={"workspace_id": workspace_id, "job_id": job_id, "days": days})
    except Exception as exc:  # system tables are a Databricks/Unity Catalog feature
        log.warning("cost report skipped (system tables unavailable): %s", str(exc).splitlines()[0])
        return
    ensure_schema(spark, settings.catalog, settings.ops_schema)
    # overwriteSchema: the table is rebuilt from scratch each run, and its columns may change between versions.
    (report.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(settings.table("ops", "cost_by_run")))


def run_cost_reconcile(spark, settings: Settings, workspace_id: str, job_id: str, days: int,
                       settle_days: int) -> None:
    from registry_lakehouse.ops.cost_reconcile import reconcile_costs
    from registry_lakehouse.spark import ensure_schema

    ensure_schema(spark, settings.catalog, settings.ops_schema)
    try:
        reconcile_costs(spark, settings.table("ops", "cost_reconciled"), workspace_id, job_id, days, settle_days)
    except Exception as exc:
        if "system.billing" not in str(exc) and "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
            raise
        log.warning("cost reconcile skipped (system tables unavailable): %s", str(exc).splitlines()[0])


def load_secrets(scope: str | None) -> None:
    """Expose Databricks secrets as env vars for the modules that need them."""
    import os

    from registry_lakehouse.spark import on_databricks

    if not scope or not on_databricks():
        return
    os.environ["REGISTRY_SECRET_SCOPE"] = scope
    from databricks.sdk.runtime import dbutils  # type: ignore[import-not-found]

    os.environ.setdefault("REGISTRY_PSEUDONYM_KEY", dbutils.secrets.get(scope=scope, key="pseudonym-key"))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="registry-lakehouse")
    ap.add_argument("stage", choices=["detect-changes", "bronze", "silver", "reference", "geo", "gold", "publish",
                                      "cost-report", "cost-reconcile", "all"])
    ap.add_argument("--country", action="append", choices=COUNTRY_CODES,
                    help="repeatable. Default: all countries")
    ap.add_argument("--landing-root")
    ap.add_argument("--catalog")
    ap.add_argument("--publish-root")
    ap.add_argument("--snapshot-date")
    ap.add_argument("--run-id")
    ap.add_argument("--geocode-batch", type=int, default=1000)
    ap.add_argument("--samples", action="store_true", help="export stage samples (synthetic data only!)")
    ap.add_argument("--secret-scope", default=None, help="Databricks secret scope (pseudonym-key, alert-webhook)")
    ap.add_argument("--workspace-id", help="cost stages: workspace of the job (in the job: {{workspace.id}})")
    ap.add_argument("--job-id", help="cost stages: job to report on (in the job: {{job.id}})")
    ap.add_argument("--cost-days", type=int, default=None,
                    help=f"cost stages: days of billing to read (default: report {DEFAULT_REPORT_DAYS}, "
                         f"reconcile {DEFAULT_RECONCILE_DAYS})")
    ap.add_argument("--settle-days", type=int, default=DEFAULT_SETTLE_DAYS,
                    help="cost-reconcile: days without new billing rows before a run is final")
    args = ap.parse_args(argv)
    if args.stage in ("cost-report", "cost-reconcile") and not (args.workspace_id and args.job_id):
        ap.error(f"{args.stage} needs --workspace-id and --job-id")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    from registry_lakehouse.spark import get_spark

    load_secrets(args.secret_scope)
    spark = get_spark()
    settings = _settings(args)
    countries = args.country or list(COUNTRY_CODES)
    started = time.monotonic()
    try:
        if args.stage in ("detect-changes", "all"):
            changes = run_detect(spark, settings)
            if args.stage == "all":
                if not changes.run:
                    log.info("nothing changed since the last run: done")
                    return 0
                countries = [c for c in changes.countries_to_process if c in countries]
        if args.stage in ("bronze", "all"):
            run_bronze(spark, settings, countries)
        if args.stage in ("silver", "all"):
            run_silver(spark, settings, countries)
        if args.stage in ("reference", "all"):
            run_reference(spark, settings)
        if args.stage in ("geo", "all"):
            run_geo(spark, settings, args.geocode_batch)
        if args.stage in ("gold", "all"):
            run_gold(spark, settings)
        if args.stage in ("publish", "all"):
            run_publish(spark, settings, args.samples)
        if args.stage == "cost-report":
            run_cost_report(spark, settings, args.workspace_id, args.job_id, args.cost_days or DEFAULT_REPORT_DAYS)
        if args.stage == "cost-reconcile":
            run_cost_reconcile(spark, settings, args.workspace_id, args.job_id,
                               args.cost_days or DEFAULT_RECONCILE_DAYS, args.settle_days)
    except Exception as exc:
        notify("ERROR", f"stage '{args.stage}' failed for {countries}", f"{type(exc).__name__}: {exc}")
        raise
    log.info("stage %s done in %.1fs", args.stage, time.monotonic() - started)
    return 0


if __name__ == "__main__":
    sys.exit(main())
