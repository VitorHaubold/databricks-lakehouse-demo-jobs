CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_inventory_daily') (
    date_key INT COMMENT 'Simulated day as yyyymmdd; joins to dim_date',
    store_id STRING COMMENT 'M5 store id; joins to dim_store',
    item_id STRING COMMENT 'M5 item id; joins to dim_item',
    closing_units INT COMMENT 'Simulated units on hand at the end of the day',
    received_units INT COMMENT 'Simulated units received from purchase orders',
    lost_sales_units INT COMMENT 'Simulated demand not served because stock ran out',
    data_source STRING COMMENT 'Always SIMULATED: this row is not real M5 data'
) USING DELTA
CLUSTER BY (store_id, item_id)
COMMENT 'SIMULATED daily inventory per store and item from an (s, S) policy; not real data';

INSERT OVERWRITE IDENTIFIER(:gold || '.fact_inventory_daily')
SELECT
    CAST(date_format(inventory_date, 'yyyyMMdd') AS INT) AS date_key,
    store_id,
    item_id,
    closing_units,
    received_units,
    lost_sales_units,
    data_source
FROM IDENTIFIER(:silver || '.sim_inventory_daily');
