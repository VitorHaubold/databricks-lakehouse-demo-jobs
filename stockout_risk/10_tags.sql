USE IDENTIFIER(:catalog || '.stockout_risk');

-- Databricks only: SET TAGS is Unity Catalog, local Spark can't run it.

ALTER TABLE silver.sim_inventory_daily SET TAGS ('layer' = 'silver', 'source' = 'simulation', 'simulated' = 'true');
ALTER TABLE silver.sim_purchase_orders SET TAGS ('layer' = 'silver', 'source' = 'simulation', 'simulated' = 'true');
ALTER TABLE stockout_risk.fact_sales_daily SET TAGS ('layer' = 'gold', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE stockout_risk.fact_weather_daily SET TAGS ('layer' = 'gold', 'source' = 'open_meteo', 'simulated' = 'false');
ALTER TABLE stockout_risk.fact_inventory_daily SET TAGS ('layer' = 'gold', 'source' = 'simulation', 'simulated' = 'true');
ALTER TABLE stockout_risk.fact_stockout_risk SET TAGS ('layer' = 'gold', 'source' = 'simulation', 'simulated' = 'true');
ALTER TABLE stockout_risk.fact_stockout_risk_store SET TAGS ('layer' = 'gold', 'source' = 'simulation', 'simulated' = 'true');
ALTER TABLE stockout_risk.fact_demand_forecast SET TAGS ('layer' = 'gold', 'source' = 'm5', 'simulated' = 'false');
ALTER VIEW stockout_risk.vw_stockout_risk_latest SET TAGS ('layer' = 'gold', 'source' = 'simulation', 'simulated' = 'true');
