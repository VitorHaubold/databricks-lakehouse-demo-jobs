"""The simulation step (`jobs/stockout_risk/01_simulate_inventory.ipynb`) on hand-made sales."""

from datetime import date

import pytest
from pipeline_parts import ensure_all_silver_tables, run_mart
from pyspark.sql import functions as F

from lakehouse.config import Names
from lakehouse.quality import ensure_ops_tables

pytestmark = pytest.mark.spark

SALES_COLUMNS = "store_id STRING, item_id STRING, sales_date DATE, units_sold INT"
SILVER = ("sales_daily", "sim_inventory_daily", "sim_purchase_orders")
FIRST = date(2016, 4, 1)


@pytest.fixture(autouse=True)
def empty_tables(spark, names):
    for table in SILVER:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('silver', table)}")
    spark.sql(f"DROP TABLE IF EXISTS {names.table('bronze', 'm5_sales_wide')}")
    for table in ("quarantine", "dq_results", "reconciliation", "pipeline_runs"):
        spark.sql(f"DROP TABLE IF EXISTS {names.table('ops', table)}")
    ensure_all_silver_tables(spark, names)
    ensure_ops_tables(spark, Names(names.ops))


def _day(offset):
    return date.fromordinal(FIRST.toordinal() + offset)


def _versions(spark, names, table):
    return spark.sql(f"DESCRIBE HISTORY {names.table('silver', table)}").count()


def _load_sales(spark, names, rows):
    spark.createDataFrame(rows, SALES_COLUMNS).createOrReplaceTempView("hand_made_sales")
    spark.sql(
        f"INSERT INTO {names.table('silver', 'sales_daily')} "
        "(store_id, item_id, sales_date, units_sold, _updated_ts) "
        "SELECT *, current_timestamp() FROM hand_made_sales"
    )


def _per_item(spark, names, table, expression):
    rows = spark.table(names.table("silver", table)).groupBy("item_id").agg(F.expr(expression))
    return {row["item_id"]: row[1] for row in rows.collect()}


def test_simulation_fills_gaps_and_skips_rerun(spark, names):
    # A has 40 days; B misses day 4. The global range is 40 days, so 80 rows are expected.
    rows = [("CA_1", "A", _day(i), 3) for i in range(40)]
    rows += [("CA_1", "B", _day(i), 2) for i in range(40) if i != 4]
    _load_sales(spark, names, rows)

    run_mart(spark, names, "01_simulate_inventory")

    inventory = spark.table(names.table("silver", "sim_inventory_daily"))
    assert inventory.count() == 80
    assert inventory.where("data_source <> 'SIMULATED'").count() == 0
    filled = inventory.where(f"item_id = 'B' AND inventory_date = DATE'{_day(4)}'").first()
    assert filled["sold_units"] + filled["lost_sales_units"] == 0
    assert spark.table(names.table("silver", "sim_purchase_orders")).count() > 0

    before = [_versions(spark, names, t) for t in ("sim_inventory_daily", "sim_purchase_orders")]
    run_mart(spark, names, "01_simulate_inventory", run_id="run-2")
    assert [
        _versions(spark, names, t) for t in ("sim_inventory_daily", "sim_purchase_orders")
    ] == before


def test_simulation_gives_the_same_numbers_as_the_function_it_replaced(spark, names):
    """Expected values were computed with the old `simulation.py` on this exact input."""
    rows = [("CA_1", "A", _day(i), 3) for i in range(40)]
    rows += [("CA_1", "B", _day(i), 2) for i in range(40) if i != 4]
    _load_sales(spark, names, rows)

    run_mart(spark, names, "01_simulate_inventory")

    inventory = "sim_inventory_daily"
    po = "sim_purchase_orders"
    assert _per_item(spark, names, inventory, "sum(closing_units)") == {"A": 1140, "B": 850}
    assert _per_item(spark, names, inventory, "sum(received_units)") == {"A": 96, "B": 65}
    assert _per_item(spark, names, inventory, "sum(sold_units)") == {"A": 120, "B": 78}
    assert _per_item(spark, names, po, "sum(qty_ordered)") == {"A": 117, "B": 65}
    assert _per_item(spark, names, po, "count(po_id)") == {"A": 5, "B": 4}
    assert _per_item(spark, names, po, "sum(CAST(is_delayed AS INT))") == {"A": 1, "B": 0}
    orders = spark.table(names.table("silver", "sim_purchase_orders"))
    assert orders.where("item_id = 'A'").orderBy("order_date").first()["po_id"] == "CA_1_A_20160411"


def test_simulation_with_no_sales_writes_nothing(spark, names):
    run_mart(spark, names, "01_simulate_inventory")

    assert spark.table(names.table("silver", "sim_inventory_daily")).count() == 0
    runs = spark.table(names.table("ops", "pipeline_runs"))
    runs = runs.where("task_name = 'simulate_inventory'")
    assert [(r["status"], r["rows_out"]) for r in runs.collect()] == [("success", 0)]
