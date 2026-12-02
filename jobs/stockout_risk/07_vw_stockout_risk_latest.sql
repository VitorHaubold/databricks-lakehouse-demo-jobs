USE IDENTIFIER(:catalog || '.stockout_risk');

CREATE OR REPLACE VIEW vw_stockout_risk_latest (
    as_of_date COMMENT 'Last sales day the risk is computed from',
    store_id COMMENT 'M5 store id',
    state_id COMMENT 'State of the store (CA, TX or WI)',
    item_id COMMENT 'M5 item id',
    dept_id COMMENT 'M5 department of the item',
    category_id COMMENT 'M5 category of the item',
    on_hand_units COMMENT 'Simulated units on hand at the end of the as-of day',
    inbound_units_7d COMMENT 'Simulated units of open, not overdue purchase orders expected within 7 days',
    forecast_units_7d COMMENT 'Forecast units for the next 7 days',
    days_of_cover COMMENT 'Days the units on hand last at the forecast rate. NULL when the forecast is 0',
    est_stockout_date COMMENT 'Estimated stockout day when it is within 7 days, else NULL',
    p_stockout COMMENT 'Probability that 7-day demand exceeds on hand plus inbound',
    risk_level COMMENT 'high, medium or low',
    top_reason COMMENT 'Main driver of a medium or high risk: delayed_po, demand_spike, no_inbound or low_cover. NULL for low risk',
    data_source COMMENT 'Always SIMULATED: stock and orders come from the simulation'
)
COMMENT 'SIMULATED stockout risk per store and item at the latest as-of day, with store and item attributes'
AS
SELECT
    to_date(CAST(r.as_of_date_key AS STRING), 'yyyyMMdd') AS as_of_date,
    r.store_id,
    s.state_id,
    r.item_id,
    i.dept_id,
    i.category_id,
    r.on_hand_units,
    r.inbound_units_7d,
    r.forecast_units_7d,
    r.days_of_cover,
    r.est_stockout_date,
    r.p_stockout,
    r.risk_level,
    r.top_reason,
    r.data_source
FROM fact_stockout_risk AS r
LEFT JOIN conformed.dim_store AS s ON r.store_id = s.store_id
LEFT JOIN conformed.dim_item AS i ON r.item_id = i.item_id
WHERE r.as_of_date_key = (SELECT max(as_of_date_key) FROM fact_stockout_risk);
