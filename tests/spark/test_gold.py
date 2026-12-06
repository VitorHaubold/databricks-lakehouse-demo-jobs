from datetime import date
from decimal import Decimal

import pytest
from pipeline_parts import ensure_all_silver_tables, gold_schema

pytestmark = pytest.mark.spark

SILVER = (
    "sales_daily",
    "item_prices_weekly",
    "calendar_days",
    "weather_daily",
    "items",
    "stores",
    "sim_inventory_daily",
)
GOLD = (
    "dim_date",
    "dim_store",
    "dim_item",
    "dim_item_price",
    "fact_sales_daily",
    "fact_weather_daily",
    "fact_inventory_daily",
)
SUNDAY = date(2016, 4, 24)
MONDAY = date(2016, 4, 25)
NEXT_WEEK = date(2016, 4, 30)  # Walmart week 11614, which has no price rows


def _drop_all(spark, names):
    for table in SILVER:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('silver', table)}")
    for table in GOLD:
        spark.sql(f"DROP TABLE IF EXISTS {names.table(gold_schema(table), table)}")


@pytest.fixture(autouse=True)
def empty_tables(spark, names):
    _drop_all(spark, names)
    ensure_all_silver_tables(spark, names)
    yield
    spark.sql("USE spark_catalog.default")
    _drop_all(spark, names)


def _fill_silver(insert):
    insert(
        "calendar_days",
        "calendar_date DATE, wm_yr_wk INT, day_name STRING, event_name_1 STRING, "
        "event_type_1 STRING, is_snap_ca BOOLEAN, is_snap_tx BOOLEAN, is_snap_wi BOOLEAN",
        [
            (SUNDAY, 11613, "Sunday", "Test event", "Cultural", True, False, False),
            (MONDAY, 11613, "Monday", None, None, False, False, True),
            (NEXT_WEEK, 11614, "Saturday", None, None, False, False, False),
        ],
    )
    insert(
        "item_prices_weekly",
        "store_id STRING, item_id STRING, wm_yr_wk INT, week_start_date DATE, "
        "sell_price DECIMAL(10,2)",
        [
            ("CA_1", "A", 11613, SUNDAY, Decimal("2.50")),
            ("TX_1", "A", 11613, SUNDAY, Decimal("9.99")),
        ],
    )
    insert(
        "sales_daily",
        "store_id STRING, item_id STRING, sales_date DATE, units_sold INT",
        [
            ("CA_1", "A", SUNDAY, 4),
            ("CA_1", "A", NEXT_WEEK, 3),
            ("CA_1", "B", SUNDAY, 2),
        ],
    )
    insert(
        "weather_daily",
        "location_id STRING, weather_date DATE, state_id STRING, temp_max_c DOUBLE, "
        "temp_min_c DOUBLE, precipitation_mm DOUBLE",
        [
            ("los_angeles", SUNDAY, "CA", 24.5, 14.0, 0.0),
            ("los_angeles", MONDAY, "CA", 25.0, 15.0, 1.2),
            ("houston", SUNDAY, "TX", 28.0, 18.0, 5.5),
        ],
    )
    insert(
        "sim_inventory_daily",
        "store_id STRING, item_id STRING, inventory_date DATE, received_units INT, "
        "lost_sales_units INT, closing_units INT, data_source STRING",
        [
            ("CA_1", "A", SUNDAY, 0, 0, 20, "SIMULATED"),
            ("CA_1", "A", MONDAY, 12, 1, 7, "SIMULATED"),
            ("CA_1", "B", SUNDAY, 0, 0, 9, "SIMULATED"),
        ],
    )


def test_dim_date_keys(spark, names, run_gold_sql, insert_silver):
    _fill_silver(insert_silver)

    run_gold_sql(["01_dim_date.sql"])

    dim = spark.table(names.table("conformed", "dim_date"))
    sunday = dim.where(f"calendar_date = DATE'{SUNDAY}'").first()
    assert sunday["date_key"] == 20160424
    assert sunday["is_weekend"] is True
    assert sunday["day_of_week"] == 1
    assert sunday["event_name"] == "Test event"
    assert sunday["wm_yr_wk"] == 11613
    monday = dim.where(f"calendar_date = DATE'{MONDAY}'").first()
    assert monday["is_weekend"] is False
    assert monday["day_of_week"] == 2
    assert dim.count() == 3


def test_dim_store_state_names(spark, names, run_gold_sql, insert_silver):
    insert_silver(
        "stores",
        "store_id STRING, state_id STRING, weather_location_id STRING",
        [
            ("CA_1", "CA", "los_angeles"),
            ("TX_1", "TX", "houston"),
            ("WI_1", "WI", "milwaukee"),
        ],
    )

    run_gold_sql(["02_dim_store.sql"])

    rows = spark.table(names.table("conformed", "dim_store")).collect()
    assert {r["store_id"]: r["state_name"] for r in rows} == {
        "CA_1": "California",
        "TX_1": "Texas",
        "WI_1": "Wisconsin",
    }


def test_fact_sales_joins_the_price_valid_on_the_day(spark, names, run_gold_sql, insert_silver):
    _fill_silver(insert_silver)

    run_gold_sql(["05_dim_item_price.sql", "02_fact_sales_daily.sql"])

    fact = spark.table(names.table("stockout_risk", "fact_sales_daily"))

    def row(item, day):
        return fact.where(f"store_id = 'CA_1' AND item_id = '{item}' AND date_key = {day}").first()

    priced = row("A", 20160424)
    assert priced["sell_price"] == Decimal("2.50")  # the CA_1 price, not the TX_1 one
    assert priced["revenue"] == Decimal("10.00")  # 4 units * 2.50
    # The next week has no price row of its own. The version stays in effect until it changes.
    assert row("A", 20160430)["sell_price"] == Decimal("2.50")
    assert row("A", 20160430)["revenue"] == Decimal("7.50")  # 3 units * 2.50
    assert row("B", 20160424)["revenue"] is None  # item B has no price at all
    assert row("B", 20160424)["units_sold"] == 2


def test_fact_grains_unique(spark, names, run_gold_sql, insert_silver):
    _fill_silver(insert_silver)

    files = [
        "05_dim_item_price.sql",
        "02_fact_sales_daily.sql",
        "03_fact_weather_daily.sql",
        "04_fact_inventory_daily.sql",
    ]
    run_gold_sql(files)
    run_gold_sql(files)  # a re-run replaces the rows, it does not append them

    expected = {
        "fact_sales_daily": (["date_key", "store_id", "item_id"], 3),
        "fact_weather_daily": (["date_key", "state_id"], 3),
        "fact_inventory_daily": (["date_key", "store_id", "item_id"], 3),
    }
    for table, (keys, rows) in expected.items():
        fact = spark.table(names.table(gold_schema(table), table))
        assert fact.count() == rows, table
        assert fact.dropDuplicates(keys).count() == rows, table
    inventory = spark.table(names.table("stockout_risk", "fact_inventory_daily"))
    assert inventory.where("data_source <> 'SIMULATED'").count() == 0
