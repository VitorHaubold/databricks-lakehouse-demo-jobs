"""The mart step `08_fact_stockout_risk_store`, run locally with a stub `dbutils`."""

import pytest
from notebooks import run_notebook

pytestmark = pytest.mark.spark

NOTEBOOK = "jobs/stockout_risk/08_fact_stockout_risk_store.ipynb"
RISK_COLUMNS = (
    "as_of_date_key INT, store_id STRING, item_id STRING, on_hand_units INT, "
    "inbound_units_7d INT, forecast_units_7d DOUBLE, risk_level STRING, top_reason STRING"
)
RISK_ROWS = [
    (20160327, "CA_1", "FOODS_3_001", 0, 0, 10.0, "high", "no_inbound"),
    (20160327, "CA_1", "FOODS_3_002", 2, 0, 12.0, "high", "no_inbound"),
    (20160327, "CA_1", "FOODS_3_003", 5, 4, 8.0, "high", "delayed_po"),
    (20160327, "CA_1", "FOODS_3_004", 40, 0, 7.0, "low", None),
    (20160327, "TX_1", "FOODS_3_001", 30, 10, 9.0, "low", None),
    (20160403, "CA_1", "FOODS_3_001", 1, 0, 11.0, "high", "no_inbound"),
]


@pytest.fixture
def risk(spark, names):
    risk_tables = ("fact_stockout_risk", "fact_stockout_risk_store")
    tables = [names.table("stockout_risk", t) for t in risk_tables]
    for table in tables:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.createDataFrame(RISK_ROWS, RISK_COLUMNS).createOrReplaceTempView("hand_made_risk")
    spark.sql(f"CREATE OR REPLACE TABLE {tables[0]} USING DELTA AS SELECT * FROM hand_made_risk")
    yield tables[1]
    for table in tables:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def _summary(spark, table) -> dict[tuple, tuple]:
    return {
        (r.as_of_date_key, r.store_id, r.risk_level, r.top_reason): (
            r.items,
            r.forecast_units_7d,
            r.on_hand_units,
            r.inbound_units_7d,
            r.data_source,
        )
        for r in spark.table(table).collect()
    }


def test_risk_store_summary_sums_items_per_store_level_and_reason(spark, names, risk):
    run_notebook(spark, NOTEBOOK, **names.widgets("stockout_risk"))

    assert _summary(spark, risk) == {
        (20160327, "CA_1", "high", "no_inbound"): (2, 22.0, 2, 0, "SIMULATED"),
        (20160327, "CA_1", "high", "delayed_po"): (1, 8.0, 5, 4, "SIMULATED"),
        (20160327, "CA_1", "low", None): (1, 7.0, 40, 0, "SIMULATED"),
        (20160327, "TX_1", "low", None): (1, 9.0, 30, 10, "SIMULATED"),
        (20160403, "CA_1", "high", "no_inbound"): (1, 11.0, 1, 0, "SIMULATED"),
    }


def test_risk_store_summary_rerun_gives_the_same_table(spark, names, risk):
    run_notebook(spark, NOTEBOOK, **names.widgets("stockout_risk"))
    first = _summary(spark, risk)
    run_notebook(spark, NOTEBOOK, **names.widgets("stockout_risk"))

    assert _summary(spark, risk) == first
    comment = spark.sql(f"DESCRIBE TABLE EXTENDED {risk}").filter("col_name = 'Comment'").first()
    assert comment.data_type.startswith("SIMULATED")
