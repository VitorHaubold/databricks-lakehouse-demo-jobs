"""The mart's example queries (`jobs/stockout_risk/analysis`) run on hand-made gold tables."""

from datetime import date, timedelta
from pathlib import Path

import pytest
from pipeline_parts import ensure_all_silver_tables, gold_schema, run_mart

pytestmark = pytest.mark.spark

ANALYSIS = Path(__file__).resolve().parents[2] / "jobs" / "stockout_risk" / "analysis"
SILVER = ("sales_daily", "calendar_days", "weather_daily", "items", "stores", "sim_inventory_daily")
GOLD = (
    "dim_date",
    "dim_store",
    "dim_item",
    "dim_item_price",
    "fact_sales_daily",
    "fact_weather_daily",
    "fact_demand_forecast",
    "fact_stockout_risk",
)
AS_OF = date(2016, 4, 24)
FILES = [p.name for p in sorted(ANALYSIS.glob("*.sql"))]
GOLD_FILES = [
    "01_dim_date.sql",
    "02_dim_store.sql",
    "03_dim_item.sql",
    "05_dim_item_price.sql",
    "02_fact_sales_daily.sql",
    "03_fact_weather_daily.sql",
    "05_fact_demand_forecast.sql",
    "06_fact_stockout_risk.sql",
]


def _drop_all(spark, names):
    spark.sql(f"DROP VIEW IF EXISTS {names.table('stockout_risk', 'vw_stockout_risk_latest')}")
    for table in GOLD:
        spark.sql(f"DROP TABLE IF EXISTS {names.table(gold_schema(table), table)}")
    for table in SILVER:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('silver', table)}")


@pytest.fixture(autouse=True)
def gold_tables(spark, names, run_gold_sql, insert_silver):
    _drop_all(spark, names)
    ensure_all_silver_tables(spark, names)
    days = [AS_OF - timedelta(days=k) for k in range(60)]
    insert_silver(
        "sales_daily",
        "store_id STRING, item_id STRING, sales_date DATE, units_sold INT",
        [("CA_1", "A", d, 3 + d.day % 2) for d in days],
    )
    insert_silver(
        "calendar_days",
        "calendar_date DATE, wm_yr_wk INT, day_name STRING",
        [(d, 11613, d.strftime("%A")) for d in days],
    )
    insert_silver(
        "weather_daily",
        "location_id STRING, weather_date DATE, state_id STRING, precipitation_mm DOUBLE",
        [("LA", d, "CA", float(d.day % 2) * 5) for d in days],
    )
    insert_silver("stores", "store_id STRING, state_id STRING", [("CA_1", "CA")])
    insert_silver(
        "items",
        "item_id STRING, dept_id STRING, category_id STRING",
        [("A", "FOODS_3", "FOODS")],
    )
    insert_silver(
        "sim_inventory_daily",
        "store_id STRING, item_id STRING, inventory_date DATE, closing_units INT",
        [("CA_1", "A", AS_OF, 5)],
    )
    run_gold_sql(GOLD_FILES, AS_OF.isoformat())
    run_mart(spark, names, "07_vw_stockout_risk_latest")
    yield
    spark.catalog.setCurrentCatalog("spark_catalog")
    spark.sql("USE spark_catalog.default")
    _drop_all(spark, names)


@pytest.mark.parametrize("file", FILES)
def test_analysis_query_returns_rows(spark, file):
    text = (ANALYSIS / file).read_text()
    # The examples use the gold catalog: the mart schema and the domain schema (conformed).
    spark.catalog.setCurrentCatalog("dev_gold")

    assert spark.sql(text.strip().rstrip(";")).count() > 0
