"""SCD Type 2 price dimension: change points, a re-run, a late week, duplicate weeks."""

import itertools
from datetime import date
from decimal import Decimal

import pytest
from pipeline_parts import run_m5
from pyspark.sql import functions as F

pytestmark = pytest.mark.spark

PRICE = "store_id STRING, item_id STRING, week_start_date DATE, sell_price DECIMAL(10,2)"
W1, W2, W3, W4 = date(2024, 1, 1), date(2024, 1, 8), date(2024, 1, 15), date(2024, 1, 22)
OPEN = date(9999, 12, 31)


@pytest.fixture
def price_tables(spark, names):
    for table in (
        names.table("conformed", "dim_item_price"),
        names.table("silver", "item_prices_weekly"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    run_m5(spark, names, "03_silver_reference", None, code_cells=2)
    yield
    for table in (
        names.table("conformed", "dim_item_price"),
        names.table("silver", "item_prices_weekly"),
    ):
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def _load(insert, rows):
    insert("item_prices_weekly", PRICE, rows)


def _versions(spark, names):
    rows = spark.table(names.table("conformed", "dim_item_price")).collect()
    return sorted(
        (
            row.store_id,
            row.item_id,
            row.effective_from,
            row.effective_to,
            row.sell_price,
            row.is_current,
        )
        for row in rows
    )


def _metrics(spark, names):
    latest = (
        spark.sql(f"DESCRIBE HISTORY {names.table('conformed', 'dim_item_price')}")
        .where("operation = 'MERGE'")
        .orderBy(F.col("version").desc())
        .first()
    )
    if latest is None:  # an empty source against an empty target writes no MERGE commit
        return {
            "numTargetRowsInserted": 0,
            "numTargetRowsUpdated": 0,
            "numTargetRowsDeleted": 0,
        }
    metrics = latest.operationMetrics or {}
    return {key: int(metrics.get(key, "0")) for key in (
        "numTargetRowsInserted",
        "numTargetRowsUpdated",
        "numTargetRowsDeleted",
    )}


def test_first_load_keeps_one_version_per_price_change(
    spark, names, run_gold_sql, insert_silver, price_tables
):
    _load(
        insert_silver,
        [
            ("CA_1", "A", W1, Decimal("1.00")),
            ("CA_1", "A", W2, Decimal("1.00")),  # same price: not a new version
            ("CA_1", "A", W3, Decimal("2.00")),
        ],
    )

    run_gold_sql(["04_dim_item_price.sql"])

    assert _versions(spark, names) == [
        ("CA_1", "A", W1, W3, Decimal("1.00"), False),
        ("CA_1", "A", W3, OPEN, Decimal("2.00"), True),
    ]


def test_rerun_on_the_same_prices_changes_nothing(
    spark, names, run_gold_sql, insert_silver, price_tables
):
    _load(insert_silver, [("CA_1", "A", W1, Decimal("1.00")), ("CA_1", "A", W3, Decimal("2.00"))])
    run_gold_sql(["04_dim_item_price.sql"])
    before = _versions(spark, names)

    run_gold_sql(["04_dim_item_price.sql"])

    assert _versions(spark, names) == before
    assert _metrics(spark, names) == {
        "numTargetRowsInserted": 0,
        "numTargetRowsUpdated": 0,
        "numTargetRowsDeleted": 0,
    }


def test_a_price_change_closes_the_previous_version(
    spark, names, run_gold_sql, insert_silver, price_tables
):
    _load(insert_silver, [("CA_1", "A", W1, Decimal("1.00")), ("CA_1", "A", W3, Decimal("2.00"))])
    run_gold_sql(["04_dim_item_price.sql"])
    _load(insert_silver, [("CA_1", "A", W4, Decimal("3.00"))])

    run_gold_sql(["04_dim_item_price.sql"])

    assert _versions(spark, names) == [
        ("CA_1", "A", W1, W3, Decimal("1.00"), False),
        ("CA_1", "A", W3, W4, Decimal("2.00"), False),
        ("CA_1", "A", W4, OPEN, Decimal("3.00"), True),
    ]


def test_a_late_week_in_the_middle_splits_the_history(
    spark, names, run_gold_sql, insert_silver, price_tables
):
    _load(insert_silver, [("CA_1", "A", W1, Decimal("1.00")), ("CA_1", "A", W3, Decimal("2.00"))])
    run_gold_sql(["04_dim_item_price.sql"])
    # Week 2 arrives after weeks 1 and 3 are already loaded, and its price is different.
    _load(insert_silver, [("CA_1", "A", W2, Decimal("1.50"))])

    run_gold_sql(["04_dim_item_price.sql"])

    versions = _versions(spark, names)
    assert versions == [
        ("CA_1", "A", W1, W2, Decimal("1.00"), False),
        ("CA_1", "A", W2, W3, Decimal("1.50"), False),
        ("CA_1", "A", W3, OPEN, Decimal("2.00"), True),
    ]
    currents = [row for row in versions if row[-1]]
    assert len(currents) == 1
    # [from, to) intervals abut and do not overlap.
    for earlier, later in itertools.pairwise(versions):
        assert earlier[3] == later[2]


def test_duplicate_weeks_collapse_to_one_version(
    spark, names, run_gold_sql, insert_silver, price_tables
):
    _load(
        insert_silver,
        [
            ("CA_1", "A", W1, Decimal("1.00")),
            ("CA_1", "A", W1, Decimal("1.00")),
            ("CA_1", "A", W2, Decimal("4.00")),
            ("CA_1", "A", W2, Decimal("4.50")),  # the higher price wins
        ],
    )

    run_gold_sql(["04_dim_item_price.sql"])

    assert _versions(spark, names) == [
        ("CA_1", "A", W1, W2, Decimal("1.00"), False),
        ("CA_1", "A", W2, OPEN, Decimal("4.50"), True),
    ]


def test_empty_prices_leave_an_empty_dimension(spark, names, run_gold_sql, price_tables):
    run_gold_sql(["04_dim_item_price.sql"])
    run_gold_sql(["04_dim_item_price.sql"])

    assert _versions(spark, names) == []
    assert _metrics(spark, names)["numTargetRowsDeleted"] == 0
