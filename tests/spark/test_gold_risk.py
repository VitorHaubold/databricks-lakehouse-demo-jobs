"""Forecast, stockout risk and the latest view (mart SQL files 07 to 09) on hand-made silver rows.

Expected values come from the formulas in plain Python, with the true Normal CDF (math.erf).
"""

import math
from datetime import date, datetime, timedelta
from statistics import pstdev

import pytest
from pipeline_parts import ensure_all_silver_tables, gold_schema, run_mart

pytestmark = pytest.mark.spark

SILVER = ("sales_daily", "items", "stores", "sim_inventory_daily", "sim_purchase_orders")
GOLD = (
    "dim_store",
    "dim_item",
    "fact_demand_forecast",
    "fact_stockout_risk",
    "vw_stockout_risk_latest",
)
FORECAST_AND_RISK = ["05_fact_demand_forecast.sql", "06_fact_stockout_risk.sql"]
AS_OF = date(2016, 4, 24)
AS_OF_KEY = 20160424
DAYS = 70


def _drop_all(spark, names):
    spark.sql(f"DROP VIEW IF EXISTS {names.table('stockout_risk', 'vw_stockout_risk_latest')}")
    for table in GOLD[:-1]:
        spark.sql(f"DROP TABLE IF EXISTS {names.table(gold_schema(table), table)}")
    for table in SILVER:
        spark.sql(f"DROP TABLE IF EXISTS {names.table('silver', table)}")


@pytest.fixture(autouse=True)
def empty_tables(spark, names):
    _drop_all(spark, names)
    ensure_all_silver_tables(spark, names)
    yield
    spark.sql("USE spark_catalog.default")
    _drop_all(spark, names)


def _days(last=AS_OF):
    return [last - timedelta(days=k) for k in range(DAYS - 1, -1, -1)]


def _fill(insert, sales, on_hand, orders=()):
    """sales: {item: {day: units}} for store CA_1; days without a row sold 0."""
    rows = [
        ("CA_1", item, day, units)
        for item, by_day in sales.items()
        for day, units in by_day.items()
    ]
    insert("sales_daily", "store_id STRING, item_id STRING, sales_date DATE, units_sold INT", rows)
    insert(
        "sim_inventory_daily",
        "store_id STRING, item_id STRING, inventory_date DATE, closing_units INT, "
        "data_source STRING",
        [("CA_1", item, AS_OF, units, "SIMULATED") for item, units in on_hand.items()],
    )
    if orders:
        insert(
            "sim_purchase_orders",
            "po_id STRING, store_id STRING, item_id STRING, order_date DATE, qty_ordered INT, "
            "expected_arrival_date DATE, actual_arrival_date DATE, is_delayed BOOLEAN, "
            "data_source STRING",
            [
                (
                    f"po{i}",
                    "CA_1",
                    item,
                    AS_OF + timedelta(o),
                    qty,
                    AS_OF + timedelta(e),
                    AS_OF + timedelta(a),
                    a > e,
                    "SIMULATED",
                )
                for i, (item, o, qty, e, a) in enumerate(orders)
            ],
        )


def _expected_forecast(by_day, as_of=AS_OF):
    """The plan's formulas: ({forecast day: units}, daily std), missing days as 0."""

    def units(day):
        return by_day.get(day, 0)

    last28 = [as_of - timedelta(k) for k in range(28)]
    last56 = [as_of - timedelta(k) for k in range(56)]
    level = sum(map(units, last28)) / 28
    mean56 = sum(map(units, last56)) / 56

    def factor(day):
        weekday = sum(units(d) for d in last56 if d.weekday() == day.weekday()) / 8
        return 1.0 if mean56 == 0 else weekday / mean56

    std = pstdev([units(d) - level * factor(d) for d in last28])
    future = [as_of + timedelta(k) for k in range(1, 8)]
    return {d: level * factor(d) for d in future}, std


def _rows(spark, names, table, where=""):
    frame = spark.table(names.table(gold_schema(table), table))
    return frame.where(where).collect() if where else frame.collect()


def _risk(spark, names, item):
    return _rows(spark, names, "fact_stockout_risk", f"item_id = '{item}'")[0]


def _key(day):
    return int(day.strftime("%Y%m%d"))


def test_forecast_constant_series(spark, names, run_gold_sql, insert_silver):
    _fill(
        insert_silver,
        {"A": dict.fromkeys(_days(), 4), "B": dict.fromkeys(_days(), 1)},
        {"A": 9, "B": 9},
    )

    run_gold_sql(FORECAST_AND_RISK[:1], AS_OF.isoformat())

    rows = _rows(spark, names, "fact_demand_forecast", "item_id = 'A'")
    assert sorted(r["forecast_date_key"] for r in rows) == [
        _key(AS_OF + timedelta(k)) for k in range(1, 8)
    ]
    assert {r["as_of_date_key"] for r in rows} == {AS_OF_KEY}
    for row in rows:
        assert row["forecast_units"] == pytest.approx(4.0)
        assert row["forecast_std"] == pytest.approx(0.0, abs=1e-12)


def test_forecast_weekly_pattern(spark, names, run_gold_sql, insert_silver):
    pattern = [1, 2, 3, 4, 5, 6, 12]  # by Python weekday, Monday first
    sales = {d: pattern[d.weekday()] for d in _days()}
    sales.pop(AS_OF - timedelta(3))  # a missing day counts as 0 units
    _fill(insert_silver, {"A": sales, "B": dict.fromkeys(_days(), 2)}, {"A": 9, "B": 9})

    run_gold_sql(FORECAST_AND_RISK[:1], AS_OF.isoformat())

    expected, std = _expected_forecast(sales)
    rows = _rows(spark, names, "fact_demand_forecast", "item_id = 'A'")
    assert len(rows) == 7
    for row in rows:
        day = datetime.strptime(str(row["forecast_date_key"]), "%Y%m%d").date()
        assert row["forecast_units"] == pytest.approx(expected[day], abs=1e-9)
        assert row["forecast_std"] == pytest.approx(std, abs=1e-9)
    assert max(expected.values()) > 2 * min(expected.values())  # the factors really differ


def test_risk_matches_normal_cdf(spark, names, run_gold_sql, insert_silver):
    noisy = {d: (i * 7) % 5 + i % 3 for i, d in enumerate(_days()) if i % 11}  # gaps sell 0
    spike = {d: 10 if d > AS_OF - timedelta(7) else 1 for d in _days()}
    orders = [("A", -3, 6, 2, 2)]  # open, expected in 2 days: inbound
    _fill(insert_silver, {"A": noisy, "B": spike}, {"A": 8, "B": 5}, orders)  # B: risky spike

    run_gold_sql(FORECAST_AND_RISK, AS_OF.isoformat())

    forecast, std = _expected_forecast(noisy)
    mu, sigma = sum(forecast.values()), std * math.sqrt(7)
    z = (8 + 6 - mu) / sigma
    expected = 1 - 0.5 * (1 + math.erf(z / math.sqrt(2)))
    row = _risk(spark, names, "A")
    assert sigma > 0
    assert 0.05 < expected < 0.95  # a z where the approximation matters
    assert abs(row["p_stockout"] - expected) < 1e-3
    assert row["inbound_units_7d"] == 6
    assert row["forecast_units_7d"] == pytest.approx(mu)
    assert row["forecast_std_7d"] == pytest.approx(sigma)
    assert row["days_of_cover"] == pytest.approx(8 / (mu / 7))
    assert row["data_source"] == "SIMULATED"
    assert _risk(spark, names, "B")["top_reason"] == "demand_spike"


def test_risk_zero_std_and_zero_forecast(spark, names, run_gold_sql, insert_silver):
    sales = {"A": dict.fromkeys(_days(), 4), "B": dict.fromkeys(_days(), 0)}
    _fill(insert_silver, sales, {"A": 10, "B": 5})

    run_gold_sql(FORECAST_AND_RISK, AS_OF.isoformat())

    constant = _risk(spark, names, "A")  # mu = 28 > supply = 10, sigma = 0
    assert constant["p_stockout"] == 1.0
    assert constant["risk_level"] == "high"
    assert constant["days_of_cover"] == pytest.approx(2.5)
    assert constant["est_stockout_date"] == AS_OF + timedelta(3)
    zero = _risk(spark, names, "B")  # mu = 0, sigma = 0
    assert zero["p_stockout"] == 0.0
    assert zero["risk_level"] == "low"
    assert zero["days_of_cover"] is None
    assert zero["est_stockout_date"] is None
    assert zero["top_reason"] is None  # low risk has no reason
    assert not _rows(spark, names, "fact_stockout_risk", "p_stockout IS NULL")


def test_overdue_po_is_delayed_reason_and_not_inbound(spark, names, run_gold_sql, insert_silver):
    orders = [
        ("A", -10, 50, -2, 3),  # open and overdue: a reason, never inbound
        ("A", -2, 10, 3, 3),  # open, expected within 7 days: inbound
        ("A", -9, 40, -4, -1),  # already arrived
        ("A", 0, 30, 9, 9),  # expected after the 7-day horizon
        ("B", -1, 15, 4, 4),
    ]
    _fill(
        insert_silver,
        {"A": dict.fromkeys(_days(), 3), "B": dict.fromkeys(_days(), 3)},
        {"A": 5, "B": 5},
        orders,
    )

    run_gold_sql(FORECAST_AND_RISK, AS_OF.isoformat())

    delayed = _risk(spark, names, "A")
    assert delayed["top_reason"] == "delayed_po"
    assert delayed["inbound_units_7d"] == 10
    assert delayed["risk_level"] == "high"  # supply 15 < mu 21
    assert delayed["on_hand_units"] == 5
    covered = _risk(spark, names, "B")
    assert covered["inbound_units_7d"] == 15
    assert covered["top_reason"] == "low_cover"


def test_one_row_per_series_per_as_of(spark, names, run_gold_sql, insert_silver):
    _fill(
        insert_silver,
        {"A": dict.fromkeys(_days(), 3), "B": dict.fromkeys(_days(), 1)},
        {"A": 5, "B": 5},
    )
    week_before = (AS_OF - timedelta(7)).isoformat()

    run_gold_sql(FORECAST_AND_RISK, AS_OF.isoformat())
    run_gold_sql(FORECAST_AND_RISK, week_before)
    run_gold_sql(FORECAST_AND_RISK, AS_OF.isoformat())  # a re-run replaces that snapshot

    risk = spark.table(names.table("stockout_risk", "fact_stockout_risk"))
    assert risk.count() == 2 * 2
    assert risk.dropDuplicates(["as_of_date_key", "store_id", "item_id"]).count() == 4
    forecast = spark.table(names.table("stockout_risk", "fact_demand_forecast"))
    assert forecast.count() == 2 * 2 * 7
    keys = ["as_of_date_key", "forecast_date_key", "store_id", "item_id"]
    assert forecast.dropDuplicates(keys).count() == 2 * 2 * 7


def test_view_shows_latest_only(spark, names, run_gold_sql, insert_silver):
    _fill(
        insert_silver,
        {"A": dict.fromkeys(_days(), 3), "B": dict.fromkeys(_days(), 1)},
        {"A": 5, "B": 5},
    )
    insert_silver("stores", "store_id STRING, state_id STRING", [("CA_1", "CA")])
    insert_silver(
        "items",
        "item_id STRING, dept_id STRING, category_id STRING",
        [("A", "FOODS_3", "FOODS"), ("B", "HOBBIES_1", "HOBBIES")],
    )
    views = ["02_dim_store.sql", "03_dim_item.sql", *FORECAST_AND_RISK]

    run_gold_sql(views)  # '' means the latest sales date, AS_OF
    run_mart(spark, names, "07_vw_stockout_risk_latest")
    run_gold_sql(views, (AS_OF - timedelta(7)).isoformat())  # an older snapshot, written later
    run_mart(spark, names, "07_vw_stockout_risk_latest")

    rows = _rows(spark, names, "vw_stockout_risk_latest")
    assert {r["as_of_date"] for r in rows} == {AS_OF}
    assert {(r["item_id"], r["state_id"], r["category_id"]) for r in rows} == {
        ("A", "CA", "FOODS"),
        ("B", "CA", "HOBBIES"),
    }
    assert {r["data_source"] for r in rows} == {"SIMULATED"}
