CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_sales_daily') (
    date_key INT COMMENT 'Day of the sales as yyyymmdd; joins to dim_date',
    store_id STRING COMMENT 'M5 store id; joins to dim_store',
    item_id STRING COMMENT 'M5 item id; joins to dim_item',
    units_sold INT COMMENT 'Units sold that day',
    sell_price DECIMAL(10,2) COMMENT 'Sell price in US dollars of the version valid on the sale date; NULL when none has started',
    revenue DECIMAL(18,2) COMMENT 'units_sold times sell_price in US dollars; NULL when there is no price'
) USING DELTA
CLUSTER BY (store_id, item_id)
COMMENT 'Units sold and revenue per store, item and day; the price is the SCD2 version in effect that day';

-- effective_to is exclusive, so the day a new price starts belongs to the new version.
-- A week with no price row does not open a gap: the previous version stays in effect until
-- the next change. A sale before the first version has a NULL price.
INSERT OVERWRITE IDENTIFIER(:gold || '.fact_sales_daily')
SELECT
    CAST(date_format(s.sales_date, 'yyyyMMdd') AS INT) AS date_key,
    s.store_id,
    s.item_id,
    s.units_sold,
    p.sell_price,
    CAST(s.units_sold * p.sell_price AS DECIMAL(18,2)) AS revenue
FROM IDENTIFIER(:silver || '.sales_daily') AS s
LEFT JOIN IDENTIFIER(:conformed || '.dim_item_price') AS p
    ON s.store_id = p.store_id
    AND s.item_id = p.item_id
    AND s.sales_date >= p.effective_from
    AND s.sales_date < p.effective_to;
