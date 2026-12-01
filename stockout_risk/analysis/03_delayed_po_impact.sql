-- How much riskier are series with an overdue purchase order (SIMULATED) than the others?
-- Latest snapshot, grouped by the main reason of the risk.
SELECT
    top_reason,
    count(*) AS series,
    count_if(risk_level = 'high') AS high_risk,
    round(avg(p_stockout), 3) AS avg_p_stockout,
    round(avg(days_of_cover), 1) AS avg_days_of_cover,
    sum(forecast_units_7d) AS forecast_units_7d
FROM stockout_risk.vw_stockout_risk_latest
GROUP BY top_reason
ORDER BY avg_p_stockout DESC;
