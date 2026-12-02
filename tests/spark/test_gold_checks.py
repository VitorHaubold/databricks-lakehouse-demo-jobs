"""The mart's gold checks step (`09_gold_checks`): stale gold or a wrong row count fails the job."""

from datetime import date

import pytest
from pipeline_parts import ensure_all_silver_tables, run_mart

pytestmark = pytest.mark.spark

SALES_DAY = date(2016, 4, 24)


@pytest.fixture(autouse=True)
def empty_tables(spark, names):
    for layer, table in (
        ("silver", "sales_daily"),
        ("stockout_risk", "fact_stockout_risk"),
        ("ops", "pipeline_runs"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS {names.table(layer, table)}")
    ensure_all_silver_tables(spark, names)


def _load(spark, names, risk_rows):
    """Silver sales for two series on SALES_DAY, gold risk rows as (as-of key, item) pairs."""
    spark.createDataFrame(
        [("CA_1", "A", SALES_DAY, 1), ("CA_1", "B", SALES_DAY, 2)],
        "store_id STRING, item_id STRING, sales_date DATE, units_sold INT",
    ).createOrReplaceTempView("hand_made_sales")
    spark.sql(
        f"INSERT INTO {names.table('silver', 'sales_daily')} "
        "(store_id, item_id, sales_date, units_sold) SELECT * FROM hand_made_sales"
    )
    spark.createDataFrame(
        [(key, "CA_1", item) for key, item in risk_rows],
        "as_of_date_key INT, store_id STRING, item_id STRING",
    ).write.saveAsTable(names.table("stockout_risk", "fact_stockout_risk"))


def test_gold_checks_pass_when_gold_matches_silver(spark, names):
    # An older snapshot with fewer rows is ignored.
    _load(spark, names, [(20160424, "A"), (20160424, "B"), (20160417, "A")])

    run_mart(spark, names, "09_gold_checks")

    runs = spark.table(names.table("ops", "pipeline_runs")).where("task_name = 'gold_checks'")
    assert [(r["status"], r["rows_out"]) for r in runs.collect()] == [("success", 2)]


def test_gold_checks_fail_on_stale_gold(spark, names):
    _load(spark, names, [(20160417, "A"), (20160417, "B")])

    with pytest.raises(RuntimeError, match="stale gold: risk as-of 2016-04-17, sales 2016-04-24"):
        run_mart(spark, names, "09_gold_checks")


def test_gold_checks_use_the_as_of_date_of_the_run(spark, names):
    _load(spark, names, [(20160417, "A"), (20160417, "B")])

    run_mart(spark, names, "09_gold_checks", as_of_date="2016-04-17")


def test_gold_checks_fail_on_a_wrong_row_count(spark, names):
    _load(spark, names, [(20160424, "A")])

    with pytest.raises(RuntimeError, match="row count: 1 risk rows, 2 series"):
        run_mart(spark, names, "09_gold_checks")
