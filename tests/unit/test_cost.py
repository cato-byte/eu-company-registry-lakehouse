"""Cost estimator: sizes, priors, calibration."""

import pytest

from registry_lakehouse.ops import cost


def test_parse_size():
    assert cost.parse_size("9.3GB") == pytest.approx(9.3)
    assert cost.parse_size("512MB") == pytest.approx(0.5)
    assert cost.parse_size("1073741824") == pytest.approx(1.0)
    with pytest.raises(ValueError):
        cost.parse_size("lots")


def test_estimate_scales_with_input_and_format():
    est = cost.estimate({"FR": 10.0, "NO": 10.0})
    fr = sum(e.dbu for e in est if e.country == "FR")
    no = sum(e.dbu for e in est if e.country == "NO")
    assert no > fr  # JSON costs more to parse than CSV
    small = sum(e.dbu for e in cost.estimate({"FR": 1.0}))
    big = sum(e.dbu for e in cost.estimate({"FR": 10.0}))
    assert 5 < big / small < 11


def test_calibration_recovers_known_coefficients(tmp_path):
    hist = tmp_path / "h.csv"
    hist.write_text("stage,input_gb,dbus\nsilver,10,5\nsilver,2,1\nbronze,4,0.8\n")
    coef = cost.calibrate(str(hist))
    assert coef["silver"] == pytest.approx(0.5)
    assert coef["bronze"] == pytest.approx(0.2)


def test_cli_renders_uncalibrated_warning(capsys):
    assert cost.main(["estimate", "--sizes", "FR=9.3GB,GB=2.6GB,NO=200MB", "--usd-per-dbu", "0.5"]) == 0
    out = capsys.readouterr().out
    assert "TOTAL" in out and "UNCALIBRATED" in out


def test_report_sql_targets_system_tables(capsys):
    cost.main(["report-sql"])
    out = capsys.readouterr().out
    assert "system.billing.usage" in out
    assert ":workspace_id" in out and ":job_id" in out and ":days" in out
    assert "job_name" not in out  # never select runs by name: it matches dev and personal copies


# --- The report query, run on local Spark against fake system tables ---------------------------

USAGE_SCHEMA = (
    "workspace_id string, cloud string, sku_name string, usage_unit string, "
    "usage_start_time timestamp, usage_end_time timestamp, usage_date date, usage_quantity double, "
    "record_type string, ingestion_date date, "
    "usage_metadata struct<job_id: string, job_run_id: string>, product_features struct<is_serverless: boolean>"
)
PRICES_SCHEMA = (
    "sku_name string, cloud string, usage_unit string, price_start_time timestamp, price_end_time timestamp, "
    "pricing struct<`default`: double, effective_list: struct<`default`: double>>"
)


@pytest.fixture
def cost_report(spark):
    """Runs REPORT_SQL for workspace 111 / job 42 over fake billing rows; returns {(run, sku): row}."""
    from datetime import date, datetime, timedelta

    day = date.today() - timedelta(days=1)
    h = datetime(day.year, day.month, day.day, 10)
    hour = timedelta(hours=1)
    old = date.today() - timedelta(days=100)

    def usage(sku, unit, qty, record="ORIGINAL", ws="111", job="42", run="r1", when=day, ingested=None):
        start = datetime(when.year, when.month, when.day, 10)
        return (ws, "AWS", sku, unit, start, start + hour, when, qty, record, ingested or when,
                (job, run), (True,))

    rows = [
        usage("JOBS_SERVERLESS", "DBU", 10.0),                                   # billed 10 ...
        usage("JOBS_SERVERLESS", "DBU", -10.0, "RETRACTION", ingested=day + timedelta(days=1)),
        usage("JOBS_SERVERLESS", "DBU", 8.0, "RESTATEMENT", ingested=day + timedelta(days=1)),  # ... really 8
        usage("STORAGE", "GB", 5.0),                                             # not measured in DBUs
        usage("UNPRICED_SKU", "DBU", 2.0),                                       # no price row at all
        usage("JOBS_SERVERLESS", "DBU", 99.0, job="43", run="dev"),              # another job (dev copy)
        usage("JOBS_SERVERLESS", "DBU", 99.0, ws="222", run="other-ws"),         # same job id, other workspace
        usage("JOBS_SERVERLESS", "DBU", 99.0, run="old", when=old),              # outside the window
    ]
    prices = [
        ("JOBS_SERVERLESS", "AWS", "DBU", h - 400 * 24 * hour, h - 200 * 24 * hour, (0.90, (0.90,))),  # expired
        ("JOBS_SERVERLESS", "AWS", "DBU", h - 200 * 24 * hour, None, (0.50, (0.35,))),  # current, promotion
        ("JOBS_SERVERLESS", "AZURE", "DBU", h - 200 * 24 * hour, None, (0.60, (0.60,))),  # other cloud
        ("STORAGE", "AWS", "DBU", h - 200 * 24 * hour, None, (1.00, (1.00,))),           # wrong unit
        ("STORAGE", "AWS", "GB", h - 200 * 24 * hour, None, (0.01, None)),               # no effective_list
    ]
    spark.createDataFrame(rows, USAGE_SCHEMA).createOrReplaceTempView("fake_billing_usage")
    spark.createDataFrame(prices, PRICES_SCHEMA).createOrReplaceTempView("fake_list_prices")
    sql = cost.report_sql("fake_billing_usage", "fake_list_prices")
    out = spark.sql(sql, args={"workspace_id": "111", "job_id": "42", "days": 7}).collect()
    return {(r.run_id, r.sku_name): r for r in out}, day


@pytest.mark.spark
def test_report_reads_only_this_job_in_this_workspace_and_window(cost_report):
    report, _ = cost_report
    assert set(report) == {("r1", "JOBS_SERVERLESS"), ("r1", "STORAGE"), ("r1", "UNPRICED_SKU")}


@pytest.mark.spark
def test_report_sums_corrections_and_uses_the_promotional_price(cost_report):
    row = cost_report[0][("r1", "JOBS_SERVERLESS")]
    assert row.usage_quantity == pytest.approx(8.0)  # 10 - 10 + 8
    assert row.list_cost_usd == pytest.approx(8.0 * 0.35)  # effective_list, not default, not the expired price
    assert row.correction_rows == 2
    assert row.unpriced_rows == 0


@pytest.mark.spark
def test_report_matches_prices_on_unit_and_falls_back_to_default(cost_report):
    row = cost_report[0][("r1", "STORAGE")]
    assert row.usage_unit == "GB"
    assert row.list_cost_usd == pytest.approx(5.0 * 0.01)  # the GB price only, counted once


@pytest.mark.spark
def test_report_keeps_unpriced_usage_and_flags_it(cost_report):
    row = cost_report[0][("r1", "UNPRICED_SKU")]
    assert row.usage_quantity == pytest.approx(2.0)
    assert row.list_cost_usd is None
    assert row.unpriced_rows == 1


@pytest.mark.spark
def test_report_shows_when_billing_last_changed(cost_report):
    from datetime import timedelta

    report, day = cost_report
    assert report[("r1", "JOBS_SERVERLESS")].last_billing_update == day + timedelta(days=1)


def test_cost_report_needs_workspace_and_job():
    from registry_lakehouse import cli

    with pytest.raises(SystemExit):
        cli.main(["cost-report", "--job-id", "42"])


def test_cost_report_passes_parameters_and_allows_new_columns(make_settings, monkeypatch):
    from registry_lakehouse import cli

    calls = {}

    class FakeWriter:
        def __getattr__(self, name):
            def step(*a, **kw):
                calls.setdefault(name, []).append(a)
                return self
            return step

    class FakeSpark:
        def sql(self, query, args=None):
            calls["args"] = args
            return type("DF", (), {"write": FakeWriter()})()

    monkeypatch.setattr("registry_lakehouse.spark.ensure_schema", lambda *a, **kw: None)
    cli.run_cost_report(FakeSpark(), make_settings("cost"), "111", "42", 7)
    assert calls["args"] == {"workspace_id": "111", "job_id": "42", "days": 7}
    assert ("overwriteSchema", "true") in calls["option"]


# --- cost-reconcile: one run's billing as it arrives over two weeks ------------------------------

@pytest.mark.spark
def test_reconcile_follows_late_usage_and_corrections(spark, make_settings):
    from datetime import date, datetime, timedelta

    from registry_lakehouse.ops.cost_reconcile import reconcile_costs
    from registry_lakehouse.spark import ensure_schema

    settings = make_settings("costrec")
    ensure_schema(spark, settings.catalog, settings.ops_schema)
    target = settings.table("ops", "cost_reconciled")
    spark.sql(f"DROP TABLE IF EXISTS {target}")

    run_day = date.today() - timedelta(days=10)
    start = datetime(run_day.year, run_day.month, run_day.day, 10)
    price_from = start - timedelta(days=200)
    spark.createDataFrame([("JOBS_SERVERLESS", "AWS", "DBU", price_from, None, (0.50, (0.50,)))],
                          PRICES_SCHEMA).createOrReplaceTempView("fake_list_prices")
    billing: list[tuple] = []

    def arrives(sku, qty, on_day, record="ORIGINAL"):
        billing.append(("111", "AWS", sku, "DBU", start, start + timedelta(hours=1), run_day, qty, record,
                        run_day + timedelta(days=on_day), ("42", "r1"), (True,)))

    def reconcile(day):
        spark.createDataFrame(billing, USAGE_SCHEMA).createOrReplaceTempView("fake_billing_usage")
        result = reconcile_costs(spark, target, "111", "42", days=45, settle_days=3,
                                 as_of=run_day + timedelta(days=day),
                                 usage_table="fake_billing_usage", prices_table="fake_list_prices")
        rows = {r.sku_name: r for r in spark.table(target).collect()}
        return result, rows

    # Day 0: first usage is billed, and one SKU has no price.
    arrives("JOBS_SERVERLESS", 10.0, on_day=0)
    arrives("UNPRICED_SKU", 1.0, on_day=0)
    result, rows = reconcile(0)
    assert (result.new, result.changed, result.finalized) == (2, 0, 0)
    assert rows["JOBS_SERVERLESS"].usage_quantity == pytest.approx(10.0)
    assert not rows["JOBS_SERVERLESS"].is_final

    # Day 1: late usage for the same run arrives.
    arrives("JOBS_SERVERLESS", 2.0, on_day=1)
    result, rows = reconcile(1)
    assert (result.new, result.changed, result.finalized) == (0, 1, 0)
    assert rows["JOBS_SERVERLESS"].usage_quantity == pytest.approx(12.0)
    assert not rows["JOBS_SERVERLESS"].is_final

    # Day 5: nothing new for 3+ days -> final. Re-running changes nothing.
    result, rows = reconcile(5)
    assert (result.changed, result.finalized) == (0, 1)
    assert rows["JOBS_SERVERLESS"].is_final and rows["JOBS_SERVERLESS"].finalized_at is not None
    assert rows["JOBS_SERVERLESS"].list_cost_usd == pytest.approx(12.0 * 0.50)

    # Day 7: Databricks corrects the run after it was final -> updated and reopened.
    arrives("JOBS_SERVERLESS", -10.0, on_day=7, record="RETRACTION")
    arrives("JOBS_SERVERLESS", 9.0, on_day=7, record="RESTATEMENT")
    result, rows = reconcile(7)
    assert (result.changed, result.reopened, result.finalized) == (1, 1, 0)
    row = rows["JOBS_SERVERLESS"]
    assert row.usage_quantity == pytest.approx(11.0)  # 10 + 2 - 10 + 9
    assert not row.is_final and row.finalized_at is None
    assert row.reopened_count == 1 and row.correction_rows == 2

    # Day 10: settled again. The unpriced SKU is never final: its cost is unknown.
    result, rows = reconcile(10)
    assert result.finalized == 1
    assert rows["JOBS_SERVERLESS"].is_final
    assert not rows["UNPRICED_SKU"].is_final and rows["UNPRICED_SKU"].unpriced_rows == 1


def test_cost_reconcile_needs_workspace_and_job():
    from registry_lakehouse import cli

    with pytest.raises(SystemExit):
        cli.main(["cost-reconcile", "--workspace-id", "111"])
