import pytest
from pipeline_parts import (
    M5_BRONZE,
    ensure_all_silver_tables,
    land_m5,
    land_weather,
    run_m5,
    run_mart,
    run_weather,
)

from lakehouse.config import Names
from lakehouse.quality import ensure_ops_tables

pytestmark = pytest.mark.spark

SILVER = (
    "sales_daily",
    "item_prices_weekly",
    "calendar_days",
    "weather_daily",
    "items",
    "stores",
    "sim_inventory_daily",
    "sim_purchase_orders",
)
OPS = ("quarantine", "dq_results", "reconciliation", "pipeline_runs")
# DAG order of the pipeline, every step through `run_notebook`. The weather job runs after the m5
# silver steps, as in the pipeline; its ingest step is skipped because the generator landed the
# weather JSON.
STEPS = (
    ("m5", "02_bronze"),
    ("m5", "03_silver_reference"),
    ("m5", "04_silver_sales"),
    ("open_meteo", "02_bronze"),
    ("open_meteo", "03_silver"),
    ("stockout_risk", "01_simulate_inventory"),
    ("m5", "05_reconcile"),
)
BAD_ROWS = 3


@pytest.fixture(autouse=True)
def empty_tables(spark, names):
    for table in SILVER:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('silver', table)}")
    for table in OPS:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('ops', table)}")
    for table in M5_BRONZE:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('bronze', table)}")
    spark.sql(f"DROP TABLE IF EXISTS {names.table('bronze', 'open_meteo_daily')}")
    ensure_all_silver_tables(spark, names)
    ensure_ops_tables(spark, Names(names.ops))


def _run_all(spark, names, run_id, root, tmp_path):
    volumes = tmp_path / "volumes"
    land_m5(root, volumes, names)
    land_weather(root, volumes, names)
    for job, step in STEPS:
        if job == "m5":
            run_m5(spark, names, step, volumes, run_id)
        elif job == "open_meteo":
            run_weather(spark, names, step, volumes, run_id)
        else:
            run_mart(spark, names, step, run_id)


def _snapshot(spark, names):
    """Row count, Delta version and a content hash (all columns) per table, plus quarantine."""
    state = {}
    tables = [names.table("silver", t) for t in SILVER]
    tables += [names.table("bronze", table) for table in M5_BRONZE]
    tables.append(names.table("bronze", "open_meteo_daily"))
    for table in tables:
        count, content = spark.sql(f"SELECT count(*), sum(hash(*)) FROM {table}").first()
        version = spark.sql(f"DESCRIBE HISTORY {table}").agg({"version": "max"}).first()[0]
        state[table] = (count, content, version)
    state["quarantine"] = spark.table(names.table("ops", "quarantine")).count()
    return state


def test_rerun_is_idempotent(spark, names, tmp_path, synthetic_with_bad_rows):
    root = synthetic_with_bad_rows(BAD_ROWS)

    _run_all(spark, names, "run-1", root, tmp_path)
    first = _snapshot(spark, names)
    assert first["quarantine"] == BAD_ROWS
    assert all(first[names.table("silver", t)][0] > 0 for t in SILVER)

    _run_all(spark, names, "run-2", root, tmp_path)
    second = _snapshot(spark, names)

    assert second == first

    reconciliation = spark.table(names.table("ops", "reconciliation"))
    assert reconciliation.where("NOT matches").count() == 0
    assert {row[0] for row in reconciliation.select("run_id").distinct().collect()} == {
        "run-1",
        "run-2",
    }
