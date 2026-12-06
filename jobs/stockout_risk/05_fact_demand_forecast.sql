CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_demand_forecast') (
    as_of_date_key INT COMMENT 'Last sales day the forecast is made from, as yyyymmdd; joins to dim_date',
    forecast_date_key INT COMMENT 'Forecast day as yyyymmdd, 1 to 7 days after the as-of day; joins to dim_date',
    store_id STRING COMMENT 'M5 store id; joins to dim_store',
    item_id STRING COMMENT 'M5 item id; joins to dim_item',
    forecast_units DOUBLE COMMENT 'Expected units sold that day: the 28-day mean times the weekday factor of the last 8 weeks',
    forecast_std DOUBLE COMMENT 'Daily standard deviation of the last 28 days around the forecast, in units'
) USING DELTA
CLUSTER BY (store_id, item_id)
COMMENT 'Daily demand forecast for the 7 days after each as-of day, per store and item; one snapshot per as-of day';

MERGE INTO IDENTIFIER(:gold || '.fact_demand_forecast') AS t
USING (
    WITH params AS (
        SELECT COALESCE(
            TRY_CAST(NULLIF(:as_of_date, '') AS DATE),
            (SELECT max(sales_date) FROM IDENTIFIER(:silver || '.sales_daily'))
        ) AS as_of
    ),
    series AS (
        SELECT DISTINCT s.store_id, s.item_id
        FROM IDENTIFIER(:silver || '.sales_daily') AS s
        CROSS JOIN params AS p
        WHERE s.sales_date <= p.as_of
    ),
    days AS (
        SELECT p.as_of, explode(sequence(date_sub(p.as_of, 55), p.as_of)) AS sales_date
        FROM params AS p
    ),
    grid AS (
        SELECT
            r.store_id,
            r.item_id,
            d.as_of,
            d.sales_date,
            dayofweek(d.sales_date) AS day_of_week,
            COALESCE(s.units_sold, 0) AS units
        FROM series AS r
        CROSS JOIN days AS d
        LEFT JOIN IDENTIFIER(:silver || '.sales_daily') AS s
            ON s.store_id = r.store_id AND s.item_id = r.item_id AND s.sales_date = d.sales_date
    ),
    level AS (
        SELECT
            store_id,
            item_id,
            sum(IF(sales_date > date_sub(as_of, 28), units, 0)) / 28 AS mean_28,
            sum(units) / 56 AS mean_56
        FROM grid
        GROUP BY store_id, item_id
    ),
    factor AS (
        SELECT
            g.store_id,
            g.item_id,
            g.day_of_week,
            IF(l.mean_56 = 0, 1.0D, (sum(g.units) / 8) / l.mean_56) AS weekday_factor
        FROM grid AS g
        JOIN level AS l ON g.store_id = l.store_id AND g.item_id = l.item_id
        GROUP BY g.store_id, g.item_id, g.day_of_week, l.mean_56
    ),
    residual AS (
        SELECT
            g.store_id,
            g.item_id,
            stddev_pop(g.units - l.mean_28 * f.weekday_factor) AS forecast_std
        FROM grid AS g
        JOIN level AS l ON g.store_id = l.store_id AND g.item_id = l.item_id
        JOIN factor AS f
            ON g.store_id = f.store_id AND g.item_id = f.item_id AND g.day_of_week = f.day_of_week
        WHERE g.sales_date > date_sub(g.as_of, 28)
        GROUP BY g.store_id, g.item_id
    ),
    future AS (
        SELECT p.as_of, explode(sequence(date_add(p.as_of, 1), date_add(p.as_of, 7))) AS forecast_date
        FROM params AS p
    )
    SELECT
        CAST(date_format(u.as_of, 'yyyyMMdd') AS INT) AS as_of_date_key,
        CAST(date_format(u.forecast_date, 'yyyyMMdd') AS INT) AS forecast_date_key,
        l.store_id,
        l.item_id,
        l.mean_28 * f.weekday_factor AS forecast_units,
        r.forecast_std
    FROM level AS l
    CROSS JOIN future AS u
    JOIN factor AS f
        ON l.store_id = f.store_id AND l.item_id = f.item_id
        AND f.day_of_week = dayofweek(u.forecast_date)
    JOIN residual AS r ON l.store_id = r.store_id AND l.item_id = r.item_id
) AS s
ON t.as_of_date_key = s.as_of_date_key
    AND t.forecast_date_key = s.forecast_date_key
    AND t.store_id = s.store_id
    AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
