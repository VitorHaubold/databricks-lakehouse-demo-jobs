"""The `m5` job after ingest: bronze, silver and reconciliation, on local Spark.

The notebooks run through `tests/notebooks.py` on the synthetic M5 files of
`tests/generate_synthetic.py`; nothing is faked. Ingest is in test_m5_ingest.py.
"""

from pathlib import Path

import pytest
from pipeline_parts import M5_BRONZE, land_m5, run_m5

pytestmark = pytest.mark.spark

SILVER = ("sales_daily", "item_prices_weekly", "calendar_days", "items", "stores")
OPS = ("quarantine", "dq_results", "reconciliation", "pipeline_runs")
SERIES_DAYS = 2 * 3 * 702  # two stores, three items, 702 day columns
FEED_WEEK_ROWS = 2 * 3 * 7  # two stores, three items, seven days


@pytest.fixture(autouse=True)
def fresh(spark, names):
    for schema, tables in (("bronze", M5_BRONZE), ("silver", SILVER), ("ops", OPS)):
        for table in tables:
            spark.sql(f"DROP TABLE IF EXISTS {names.table(schema, table)}")


def _landing(volumes, names):
    return volumes / names.catalog / "landing" / "m5"


def _count(spark, names, schema, table):
    return spark.table(names.table(schema, table)).count()


def _version(spark, names, schema, table):
    history = spark.sql(f"DESCRIBE HISTORY {names.table(schema, table)}")
    return history.agg({"version": "max"}).first()[0]


def _csv_rows(folder: Path) -> int:
    return sum(len(path.read_text().splitlines()) - 1 for path in folder.rglob("*.csv"))


def _run(spark, names, volumes, steps, run_id="run-1"):
    for step in steps:
        run_m5(spark, names, step, volumes, run_id)


def _checked(spark, names, run_id, table):
    """Rows the silver step checked: `rows_checked` of the first rule of `table` in this run."""
    rows = (
        spark.table(names.table("ops", "dq_results"))
        .where(f"run_id = '{run_id}' AND table_name = '{table}' AND rule_name = 'keys_not_null'")
        .collect()
    )
    return sum(row.rows_checked for row in rows)


# --- bronze ---------------------------------------------------------------------------------


def test_m5_bronze_loads_every_file_row_as_strings(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names)

    _run(spark, names, tmp_path, ["02_bronze"])

    landing = _landing(tmp_path, names)
    for table, folder in zip(
        M5_BRONZE, ("sales_wide", "sales_feed", "calendar", "sell_prices"), strict=True
    ):
        assert _count(spark, names, "bronze", table) == _csv_rows(landing / folder), table
    wide = spark.table(names.table("bronze", "m5_sales_wide"))
    assert {f.dataType.simpleString() for f in wide.schema if f.name.startswith("d_")} == {"string"}
    assert {"_ingest_ts", "_source_file", "_rescued_data"} <= set(wide.columns)
    feed = spark.table(names.table("bronze", "m5_sales_feed"))
    assert {r.week for r in feed.select("week").distinct().collect()} == {"1", "2", "3", "4"}


def test_m5_bronze_skips_files_already_loaded(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names)
    _run(spark, names, tmp_path, ["02_bronze"])
    before = {t: _count(spark, names, "bronze", t) for t in M5_BRONZE}
    # An Auto Loader load stored `/Volumes/...` (or `dbfs:/Volumes/...`); a batch read says
    # `file:/...` here and `dbfs:/Volumes/...` on Databricks. None of them may load a file twice.
    for table in M5_BRONZE:
        spark.sql(
            f"UPDATE {names.table('bronze', table)} "
            "SET _source_file = regexp_replace(_source_file, '^file:', '')"
        )

    _run(spark, names, tmp_path, ["02_bronze"], "run-2")

    assert {t: _count(spark, names, "bronze", t) for t in M5_BRONZE} == before


def test_m5_bronze_loads_only_the_new_file(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names, weeks=(1,))
    _run(spark, names, tmp_path, ["02_bronze"])
    assert _count(spark, names, "bronze", "m5_sales_feed") == FEED_WEEK_ROWS

    land_m5(synthetic_root, tmp_path, names, weeks=(1, 2))
    _run(spark, names, tmp_path, ["02_bronze"], "run-2")

    assert _count(spark, names, "bronze", "m5_sales_feed") == 2 * FEED_WEEK_ROWS


def test_m5_bronze_without_a_landed_feed_keeps_an_empty_table(
    spark, names, tmp_path, synthetic_root
):
    land_m5(synthetic_root, tmp_path, names, weeks=())

    _run(spark, names, tmp_path, ["02_bronze"])

    assert _count(spark, names, "bronze", "m5_sales_feed") == 0
    assert _count(spark, names, "bronze", "m5_sales_wide") > 0


# --- silver ---------------------------------------------------------------------------------


def _build(spark, names, volumes, run_id="run-1"):
    _run(spark, names, volumes, ["02_bronze", "03_silver_reference", "04_silver_sales"], run_id)


def test_silver_unpivots_the_backfill_and_types_the_reference_tables(
    spark, names, tmp_path, synthetic_root
):
    land_m5(synthetic_root, tmp_path, names, weeks=())

    _build(spark, names, tmp_path)

    sales = spark.table(names.table("silver", "sales_daily"))
    assert sales.count() == SERIES_DAYS
    assert sales.where("record_source = 'legacy_backfill'").count() == SERIES_DAYS
    assert sales.where("sales_date IS NULL OR units_sold IS NULL").count() == 0
    assert _count(spark, names, "silver", "items") == 3
    stores = spark.table(names.table("silver", "stores")).collect()
    assert {r.weather_location_id for r in stores} == {"los_angeles", "houston"}
    assert _count(spark, names, "silver", "calendar_days") > 0
    prices = spark.table(names.table("silver", "item_prices_weekly"))
    assert prices.where("week_start_date IS NULL OR sell_price IS NULL").count() == 0


def test_replayed_week_reaches_silver(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names, weeks=())
    _build(spark, names, tmp_path)
    assert _count(spark, names, "silver", "sales_daily") == SERIES_DAYS

    land_m5(synthetic_root, tmp_path, names, weeks=(1,))  # what `make replay WEEK=1` does
    _build(spark, names, tmp_path, "run-2")

    sales = spark.table(names.table("silver", "sales_daily"))
    feed = sales.where("record_source = 'weekly_feed'")
    assert feed.count() == FEED_WEEK_ROWS
    assert sales.count() == SERIES_DAYS + FEED_WEEK_ROWS
    assert feed.where("units_sold IS NULL OR sales_date <= DATE'2016-03-27'").count() == 0


def test_silver_processes_only_new_bronze_rows(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names, weeks=(1,))
    _build(spark, names, tmp_path)
    land_m5(synthetic_root, tmp_path, names, weeks=(1, 2))

    _build(spark, names, tmp_path, "run-2")

    assert _checked(spark, names, "run-2", "sales_daily") == FEED_WEEK_ROWS
    assert _count(spark, names, "silver", "sales_daily") == SERIES_DAYS + 2 * FEED_WEEK_ROWS
    runs = spark.table(names.table("ops", "pipeline_runs")).where("run_id = 'run-2'").collect()
    rows = {r.task_name: r.rows_out for r in runs}
    assert rows == {
        "bronze_m5": FEED_WEEK_ROWS,
        "silver_reference": 0,
        "silver_sales_daily": FEED_WEEK_ROWS,
    }


def test_bad_feed_rows_are_quarantined_and_not_in_silver(
    spark, names, tmp_path, synthetic_bad_root
):
    land_m5(synthetic_bad_root, tmp_path, names)

    _build(spark, names, tmp_path)

    quarantine = spark.table(names.table("ops", "quarantine")).where("source_table = 'sales_daily'")
    assert quarantine.count() == 5
    sales = spark.table(names.table("silver", "sales_daily"))
    assert sales.count() == SERIES_DAYS + 4 * FEED_WEEK_ROWS
    assert sales.where("units_sold < 0 OR store_id = 'ZZ_9' OR item_id = ''").count() == 0


def test_m5_job_is_idempotent(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names)
    steps = ["02_bronze", "03_silver_reference", "04_silver_sales", "05_reconcile"]
    _run(spark, names, tmp_path, steps)
    tables = [("bronze", t) for t in M5_BRONZE] + [("silver", t) for t in SILVER]
    first = {t: (_count(spark, names, *t), _version(spark, names, *t)) for t in tables}

    _run(spark, names, tmp_path, steps, "run-2")

    assert {t: (_count(spark, names, *t), _version(spark, names, *t)) for t in tables} == first
    runs = spark.table(names.table("ops", "pipeline_runs")).where("run_id = 'run-2'").collect()
    assert {r.task_name: r.rows_out for r in runs} == {
        "bronze_m5": 0,
        "silver_reference": 0,
        "silver_sales_daily": 0,
        "reconcile": 2,
    }


# --- reconciliation -------------------------------------------------------------------------


def test_reconciliation_matches_on_clean_backfill(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names, weeks=())
    _build(spark, names, tmp_path)

    _run(spark, names, tmp_path, ["05_reconcile"])

    rows = spark.table(names.table("ops", "reconciliation")).collect()
    assert [(r.check_name, r.matches) for r in rows] == [
        ("rows_x_day_columns", True),
        ("total_units", True),
    ]
    assert rows[0].legacy_value == rows[0].lakehouse_value == SERIES_DAYS


def test_reconciliation_records_then_fails_on_a_missing_row(spark, names, tmp_path, synthetic_root):
    land_m5(synthetic_root, tmp_path, names, weeks=())
    _build(spark, names, tmp_path)
    table = names.table("silver", "sales_daily")
    gone = spark.table(table).first()
    spark.sql(
        f"DELETE FROM {table} WHERE store_id = '{gone.store_id}' AND item_id = '{gone.item_id}' "
        f"AND sales_date = DATE'{gone.sales_date}'"
    )

    with pytest.raises(RuntimeError, match="rows_x_day_columns"):
        _run(spark, names, tmp_path, ["05_reconcile"])

    rows = spark.table(names.table("ops", "reconciliation")).collect()
    assert len(rows) == 2 and not all(r.matches for r in rows)
