"""dq_checks fails a run whose tables differ from the declared columns or break the contract."""

from datetime import date, timedelta

import pytest
import requests
from pipeline_parts import (
    DECLARED,
    JOBS_DIR,
    ensure_all_silver_tables,
    run_mart,
    run_weather,
)

from lakehouse.config import Names
from lakehouse.quality import ensure_ops_tables
from lakehouse.tasks import main

pytestmark = pytest.mark.spark

GOLD_FILES = [
    "01_dim_date.sql",
    "02_dim_store.sql",
    "03_dim_item.sql",
    "04_dim_item_price.sql",
    "02_fact_sales_daily.sql",
    "03_fact_weather_daily.sql",
    "04_fact_inventory_daily.sql",
    "05_fact_demand_forecast.sql",
    "06_fact_stockout_risk.sql",
    "10_fact_item_demand_weekly.sql",
]
VIEW = "gold.stockout_risk.vw_stockout_risk_latest"
SALES_DAY = date(2016, 4, 24)
DIM_ITEM = "item_id STRING, dept_id STRING, category_id STRING"


class _Response:
    status_code = 200
    text = ""

    def __init__(self, url):
        query = dict(part.split("=") for part in url.split("?")[1].split("&"))
        start, end = date.fromisoformat(query["start_date"]), date.fromisoformat(query["end_date"])
        days = [(start + timedelta(days=n)).isoformat() for n in range((end - start).days + 1)]
        metrics = ("temperature_2m_max", "temperature_2m_min", "precipitation_sum")
        self._payload = {"daily": {"time": days, **{m: [1.0] * len(days) for m in metrics}}}

    def json(self):
        return self._payload


@pytest.fixture
def pipeline_tables(spark, names, run_gold_sql, insert_silver, tmp_path, monkeypatch):
    """Every declared table, built the way the pipeline builds it, with two series of sales."""
    spark.sql(f"DROP VIEW IF EXISTS {names.table(*VIEW.split('.'))}")
    for key in DECLARED:
        spark.sql(f"DROP TABLE IF EXISTS {names.table(*key.split('.'))}")
    ensure_all_silver_tables(spark, names)
    ensure_ops_tables(spark, Names(names.ops))
    run_gold_sql(GOLD_FILES)
    run_mart(spark, names, "07_vw_stockout_risk_latest")
    run_mart(spark, names, "08_fact_stockout_risk_store")
    insert_silver(
        "sales_daily",
        "store_id STRING, item_id STRING, sales_date DATE, units_sold INT",
        [("CA_1", "A", SALES_DAY, 1), ("CA_1", "B", SALES_DAY, 2)],
    )
    monkeypatch.setattr(requests, "get", lambda url, timeout=None: _Response(url))
    for step in ("01_ingest", "02_bronze", "03_silver"):  # the weather job: all three tables
        run_weather(spark, names, step, tmp_path / "volumes", "setup")
    spark.sql(
        f"INSERT INTO {names.table('stockout_risk', 'fact_stockout_risk')} "
        "(as_of_date_key, store_id, item_id) VALUES "
        "(20160424, 'CA_1', 'A'), (20160424, 'CA_1', 'B')"
    )
    spark.sql(f"CREATE TABLE IF NOT EXISTS {names.table('silver', 'scratch')} (a INT) USING DELTA")


def _dq_checks():
    return main(
        [
            "--task",
            "dq_checks",
            "--env",
            "dev",
            "--domain",
            "sample_retail",
            "--run-id",
            "r1",
            "--jobs-dir",
            str(JOBS_DIR),
        ]
    )


def _recreate_dim_item(spark, names, columns):
    table = names.table("conformed", "dim_item")
    spark.sql(f"DROP TABLE {table}")
    spark.sql(f"CREATE TABLE {table} ({columns}) USING DELTA")


def test_dq_checks_passes_with_no_weekly_feed_and_no_sales(spark, names, run_gold_sql):
    """A fresh environment has empty tables and no released weekly file. dq_checks still passes,
    and the mart's own checks succeed because there is nothing to compare."""
    spark.sql(f"DROP VIEW IF EXISTS {names.table(*VIEW.split('.'))}")
    for key in DECLARED:
        spark.sql(f"DROP TABLE IF EXISTS {names.table(*key.split('.'))}")
    ensure_all_silver_tables(spark, names)
    ensure_ops_tables(spark, Names(names.ops))
    run_weather(spark, names, "01_ingest", None, code_cells=2)  # ops.ingest_watermarks
    run_weather(spark, names, "02_bronze", None, code_cells=2)  # bronze.open_meteo_daily
    run_gold_sql(GOLD_FILES)
    run_mart(spark, names, "07_vw_stockout_risk_latest")
    run_mart(spark, names, "08_fact_stockout_risk_store")
    run_mart(spark, names, "09_gold_checks")

    assert _dq_checks() == 0


def test_dq_checks_passes_when_the_tables_match_what_the_code_declares(pipeline_tables):
    assert _dq_checks() == 0  # an undeclared table (silver.scratch) is ignored


def test_dq_checks_fails_on_an_added_a_removed_and_a_retyped_column(spark, names, pipeline_tables):
    cases = [
        (DIM_ITEM + ", extra INT", "conformed.dim_item: unexpected column extra"),
        ("item_id STRING, dept_id STRING", "conformed.dim_item: column category_id missing"),
        (
            "item_id STRING, dept_id INT, category_id STRING",
            "conformed.dim_item: dept_id is int, declared string",
        ),
    ]
    for columns, message in cases:
        _recreate_dim_item(spark, names, columns)

        with pytest.raises(RuntimeError, match="Data quality checks failed") as failure:
            _dq_checks()

        assert f"schema drift {message}" in str(failure.value)


def test_dq_checks_fails_when_a_view_loses_a_contract_column(spark, names, pipeline_tables):
    spark.sql(
        f"CREATE OR REPLACE VIEW {names.table(*VIEW.split('.'))} "
        "AS SELECT store_id, item_id FROM " + names.table("stockout_risk", "fact_stockout_risk")
    )

    with pytest.raises(RuntimeError) as failure:
        _dq_checks()

    assert f"contract {VIEW}: column p_stockout missing" in str(failure.value)
