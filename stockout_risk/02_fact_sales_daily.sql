USE IDENTIFIER(:catalog || '.stockout_risk');

CREATE TABLE IF NOT EXISTS fact_sales_daily (
    date_key INT COMMENT 'Day of the sales as yyyymmdd; joins to dim_date',
    store_id STRING COMMENT 'M5 store id; joins to dim_store',
    item_id STRING COMMENT 'M5 item id; joins to dim_item',
    units_sold INT COMMENT 'Units sold that day',
    sell_price DECIMAL(10,2) COMMENT 'Sell price in US dollars that week; NULL when the week has no price',
    revenue DECIMAL(18,2) COMMENT 'units_sold times sell_price in US dollars; NULL when there is no price'
) USING DELTA
CLUSTER BY (store_id, item_id)
COMMENT 'Units sold and revenue per store, item and day; the price is the weekly sell price';

INSERT OVERWRITE fact_sales_daily
SELECT
    CAST(date_format(s.sales_date, 'yyyyMMdd') AS INT) AS date_key,
    s.store_id,
    s.item_id,
    s.units_sold,
    p.sell_price,
    CAST(s.units_sold * p.sell_price AS DECIMAL(18,2)) AS revenue
FROM silver.sales_daily AS s
LEFT JOIN silver.calendar_days AS c
    ON s.sales_date = c.calendar_date
LEFT JOIN silver.item_prices_weekly AS p
    ON s.store_id = p.store_id AND s.item_id = p.item_id AND c.wm_yr_wk = p.wm_yr_wk;
