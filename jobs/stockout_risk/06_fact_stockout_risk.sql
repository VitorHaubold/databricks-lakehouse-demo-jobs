CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_stockout_risk') (
    as_of_date_key INT COMMENT 'Last sales day the risk is computed from, as yyyymmdd; joins to dim_date',
    store_id STRING COMMENT 'M5 store id; joins to dim_store',
    item_id STRING COMMENT 'M5 item id; joins to dim_item',
    on_hand_units INT COMMENT 'Simulated units on hand at the end of the as-of day (0 when no simulated row)',
    inbound_units_7d INT COMMENT 'Simulated units of open, not overdue purchase orders expected within 7 days',
    forecast_units_7d DOUBLE COMMENT 'Forecast units for the next 7 days (sum of fact_demand_forecast)',
    forecast_std_7d DOUBLE COMMENT 'Standard deviation of the 7-day demand: daily forecast_std times sqrt(7)',
    days_of_cover DOUBLE COMMENT 'Days the units on hand last at the forecast rate. NULL when the forecast is 0',
    est_stockout_date DATE COMMENT 'As-of day plus days_of_cover rounded up, when that is within 7 days, else NULL',
    p_stockout DOUBLE COMMENT 'Probability that 7-day demand exceeds on hand plus inbound (Normal approximation)',
    risk_level STRING COMMENT 'high when p_stockout is 0.6 or more, medium from 0.3, else low',
    top_reason STRING COMMENT 'Main driver of a medium or high risk, first match: delayed_po, demand_spike, no_inbound, low_cover. NULL for low risk',
    data_source STRING COMMENT 'Always SIMULATED: stock and orders come from the simulation, not real M5 data'
) USING DELTA
CLUSTER BY (store_id, item_id)
COMMENT 'SIMULATED 7-day stockout risk per store and item with its main reason; one snapshot per as-of day';

MERGE INTO IDENTIFIER(:gold || '.fact_stockout_risk') AS t
USING (
    WITH params AS (
        SELECT
            as_of,
            CAST(date_format(as_of, 'yyyyMMdd') AS INT) AS as_of_date_key
        FROM (
            SELECT COALESCE(
                TRY_CAST(NULLIF(:as_of_date, '') AS DATE),
                (SELECT max(sales_date) FROM IDENTIFIER(:silver || '.sales_daily'))
            ) AS as_of
        )
    ),
    forecast AS (
        SELECT
            f.store_id,
            f.item_id,
            sum(f.forecast_units) AS mu,
            max(f.forecast_std) * sqrt(7) AS sigma
        FROM IDENTIFIER(:gold || '.fact_demand_forecast') AS f
        JOIN params AS p ON f.as_of_date_key = p.as_of_date_key
        GROUP BY f.store_id, f.item_id
    ),
    sales AS (
        SELECT
            s.store_id,
            s.item_id,
            sum(IF(s.sales_date > date_sub(p.as_of, 7), s.units_sold, 0)) AS units_7d,
            sum(IF(s.sales_date <= date_sub(p.as_of, 7), s.units_sold, 0)) / 28 AS mean_prev_28
        FROM IDENTIFIER(:silver || '.sales_daily') AS s
        CROSS JOIN params AS p
        WHERE s.sales_date BETWEEN date_sub(p.as_of, 34) AND p.as_of
        GROUP BY s.store_id, s.item_id
    ),
    orders AS (
        SELECT
            o.store_id,
            o.item_id,
            max(o.expected_arrival_date <= p.as_of) AS has_overdue,
            sum(IF(o.expected_arrival_date > p.as_of
                AND o.expected_arrival_date <= date_add(p.as_of, 7), o.qty_ordered, 0)) AS inbound
        FROM IDENTIFIER(:silver || '.sim_purchase_orders') AS o
        CROSS JOIN params AS p
        WHERE o.order_date <= p.as_of AND p.as_of < o.actual_arrival_date
        GROUP BY o.store_id, o.item_id
    ),
    base AS (
        SELECT
            p.as_of,
            p.as_of_date_key,
            f.store_id,
            f.item_id,
            COALESCE(i.closing_units, 0) AS on_hand_units,
            CAST(COALESCE(o.inbound, 0) AS INT) AS inbound_units_7d,
            f.mu,
            f.sigma,
            COALESCE(o.has_overdue, FALSE) AS has_overdue,
            COALESCE(s.units_7d, 0) AS units_7d,
            COALESCE(s.mean_prev_28, 0) AS mean_prev_28
        FROM forecast AS f
        CROSS JOIN params AS p
        LEFT JOIN IDENTIFIER(:silver || '.sim_inventory_daily') AS i
            ON i.store_id = f.store_id AND i.item_id = f.item_id AND i.inventory_date = p.as_of
        LEFT JOIN orders AS o ON o.store_id = f.store_id AND o.item_id = f.item_id
        LEFT JOIN sales AS s ON s.store_id = f.store_id AND s.item_id = f.item_id
    ),
    scored AS (
        SELECT
            *,
            IF(mu = 0, NULL, on_hand_units / (mu / 7)) AS days_of_cover,
            CASE
                WHEN sigma > 0 THEN 1 - 1 / (1 + exp(-(1.5976 * z + 0.070566 * pow(z, 3))))
                WHEN mu > on_hand_units + inbound_units_7d THEN 1.0D
                ELSE 0.0D
            END AS p_stockout
        FROM (
            SELECT
                *,
                IF(sigma > 0,
                    greatest(-8.0D, least(8.0D, (on_hand_units + inbound_units_7d - mu) / sigma)),
                    NULL) AS z
            FROM base
        )
    )
    SELECT
        as_of_date_key,
        store_id,
        item_id,
        on_hand_units,
        inbound_units_7d,
        mu AS forecast_units_7d,
        sigma AS forecast_std_7d,
        days_of_cover,
        IF(days_of_cover <= 7, date_add(as_of, CAST(ceil(days_of_cover) AS INT)), NULL)
            AS est_stockout_date,
        p_stockout,
        CASE WHEN p_stockout >= 0.6 THEN 'high' WHEN p_stockout >= 0.3 THEN 'medium' ELSE 'low' END
            AS risk_level,
        CASE
            WHEN p_stockout < 0.3 THEN NULL
            WHEN has_overdue THEN 'delayed_po'
            WHEN units_7d > 1.5 * 7 * mean_prev_28 THEN 'demand_spike'
            WHEN inbound_units_7d = 0 THEN 'no_inbound'
            ELSE 'low_cover'
        END AS top_reason,
        'SIMULATED' AS data_source
    FROM scored
) AS s
ON t.as_of_date_key = s.as_of_date_key AND t.store_id = s.store_id AND t.item_id = s.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
