"""Weekly demand mart: a 4-week average that counts a missing week as zero, and the rank."""

from datetime import date

import pytest
from pipeline_parts import run_m5

pytestmark = pytest.mark.spark

CALENDAR = (
    "calendar_date DATE, wm_yr_wk INT, day_name STRING, event_name_1 STRING, "
    "event_type_1 STRING, is_snap_ca BOOLEAN, is_snap_tx BOOLEAN, is_snap_wi BOOLEAN"
)
WEEKS = (
    (date(2024, 1, 1), 1),
    (date(2024, 1, 8), 2),
    (date(2024, 1, 15), 3),
    (date(2024, 1, 22), 4),
)


@pytest.fixture
def weekly(spark, names):
    for table in (
        names.table("silver", "calendar_days"),
        names.table("silver", "sales_daily"),
        names.table("conformed", "dim_date"),
        names.table("gold", "stockout_risk", "fact_item_demand_weekly"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    # The silver CREATE is the second code cell of the reference and sales notebooks.
    run_m5(spark, names, "03_silver_reference", None, code_cells=2)
    run_m5(spark, names, "04_silver_sales", None, code_cells=2)
    yield
    for table in (
        names.table("conformed", "dim_date"),
        names.table("gold", "stockout_risk", "fact_item_demand_weekly"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def _calendar(insert):
    insert(
        "calendar_days",
        CALENDAR,
        [(day, week, "Monday", None, None, False, False, False) for day, week in WEEKS],
    )


def _row(frame, item, week):
    return frame.where(f"item_id = '{item}' AND wm_yr_wk = {week}").first()


def test_rolling_average_counts_a_missing_week_as_zero(
    spark, names, run_gold_sql, insert_silver, weekly
):
    _calendar(insert_silver)
    insert_silver(
        "sales_daily",
        "store_id STRING, item_id STRING, sales_date DATE, units_sold INT",
        [
            ("CA_1", "A", date(2024, 1, 1), 10),
            # week 2 has no sales
            ("CA_1", "A", date(2024, 1, 15), 10),
            ("CA_1", "A", date(2024, 1, 22), 10),
            ("CA_1", "B", date(2024, 1, 22), 10),
            ("CA_1", "C", date(2024, 1, 22), 5),
        ],
    )
    run_gold_sql(["01_dim_date.sql", "10_fact_item_demand_weekly.sql"])
    fact = spark.table(names.table("gold", "stockout_risk", "fact_item_demand_weekly"))

    gap = _row(fact, "A", 2)
    assert gap.units == 0
    assert gap.units_4w_avg == 5.0  # (10 + 0) / 2
    assert gap.units_wow_change == -10
    assert _row(fact, "A", 1).units_wow_change is None
    assert _row(fact, "A", 4).units_4w_avg == 7.5  # (10 + 0 + 10 + 10) / 4
    # B and A both sold 10 in week 4, so they share rank 1. C is next.
    assert _row(fact, "A", 4).demand_rank_in_store == 1
    assert _row(fact, "B", 4).demand_rank_in_store == 1
    assert _row(fact, "C", 4).demand_rank_in_store == 2
    latest = {(row.item_id, row.wm_yr_wk) for row in fact.where("is_latest_week").collect()}
    assert latest == {("A", 4), ("B", 4), ("C", 4)}

    run_gold_sql(["10_fact_item_demand_weekly.sql"])
    again = spark.table(names.table("gold", "stockout_risk", "fact_item_demand_weekly"))
    assert sorted(again.collect()) == sorted(fact.collect())


def test_no_sales_leaves_the_weekly_fact_empty(spark, names, run_gold_sql, insert_silver, weekly):
    _calendar(insert_silver)

    run_gold_sql(["01_dim_date.sql", "10_fact_item_demand_weekly.sql"])

    fact = spark.table(names.table("gold", "stockout_risk", "fact_item_demand_weekly"))
    assert fact.count() == 0
