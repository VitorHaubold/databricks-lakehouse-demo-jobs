-- Which stores have the most series at risk of a stockout in the next 7 days?
-- Reads the latest snapshot. Stock and orders are SIMULATED, so the risk is too.
SELECT
    store_id,
    state_id,
    count(*) AS series,
    count_if(risk_level = 'high') AS high_risk,
    count_if(risk_level = 'medium') AS medium_risk,
    round(avg(p_stockout), 3) AS avg_p_stockout,
    round(max(p_stockout), 3) AS max_p_stockout
FROM stockout_risk.vw_stockout_risk_latest
GROUP BY store_id, state_id
ORDER BY high_risk DESC, avg_p_stockout DESC;
