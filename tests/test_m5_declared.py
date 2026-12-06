"""The declared m5 tables still have the columns they had as `sources.m5` (no Spark needed)."""

from pipeline_parts import DECLARED

# The columns of the eight declared m5 tables when they belonged to `sources.m5`, in order.
OLD_DECLARED = {
    "bronze.m5.m5_sales_feed": [
        ("store_id", "string"),
        ("item_id", "string"),
        ("date", "string"),
        ("units", "string"),
        ("week", "string"),
        ("_rescued_data", "string"),
        ("_ingest_ts", "timestamp"),
        ("_source_file", "string"),
    ],
    "bronze.m5.m5_calendar": [
        ("date", "string"),
        ("wm_yr_wk", "string"),
        ("weekday", "string"),
        ("wday", "string"),
        ("month", "string"),
        ("year", "string"),
        ("d", "string"),
        ("event_name_1", "string"),
        ("event_type_1", "string"),
        ("event_name_2", "string"),
        ("event_type_2", "string"),
        ("snap_CA", "string"),
        ("snap_TX", "string"),
        ("snap_WI", "string"),
        ("_rescued_data", "string"),
        ("_ingest_ts", "timestamp"),
        ("_source_file", "string"),
    ],
    "bronze.m5.m5_sell_prices": [
        ("store_id", "string"),
        ("item_id", "string"),
        ("wm_yr_wk", "string"),
        ("sell_price", "string"),
        ("_rescued_data", "string"),
        ("_ingest_ts", "timestamp"),
        ("_source_file", "string"),
    ],
    "silver.sales_daily": [
        ("store_id", "string"),
        ("item_id", "string"),
        ("sales_date", "date"),
        ("units_sold", "int"),
        ("record_source", "string"),
        ("_updated_ts", "timestamp"),
    ],
    "silver.item_prices_weekly": [
        ("store_id", "string"),
        ("item_id", "string"),
        ("wm_yr_wk", "int"),
        ("week_start_date", "date"),
        ("sell_price", "decimal(10,2)"),
        ("_updated_ts", "timestamp"),
    ],
    "silver.calendar_days": [
        ("calendar_date", "date"),
        ("d_code", "string"),
        ("wm_yr_wk", "int"),
        ("day_name", "string"),
        ("event_name_1", "string"),
        ("event_type_1", "string"),
        ("event_name_2", "string"),
        ("event_type_2", "string"),
        ("is_snap_ca", "boolean"),
        ("is_snap_tx", "boolean"),
        ("is_snap_wi", "boolean"),
        ("_updated_ts", "timestamp"),
    ],
    "silver.items": [
        ("item_id", "string"),
        ("dept_id", "string"),
        ("category_id", "string"),
        ("_updated_ts", "timestamp"),
    ],
    "silver.stores": [
        ("store_id", "string"),
        ("state_id", "string"),
        ("weather_location_id", "string"),
        ("_updated_ts", "timestamp"),
    ],
}


def test_the_declared_columns_are_the_ones_of_the_source_it_replaces():
    for table, columns in OLD_DECLARED.items():
        assert list(DECLARED[table].items()) == columns, table
    # The 702-column table is written with saveAsTable and left undeclared on purpose.
    assert "bronze.m5.m5_sales_wide" not in DECLARED
