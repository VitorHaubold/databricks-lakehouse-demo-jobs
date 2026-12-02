USE IDENTIFIER(:catalog || '.conformed');

-- Databricks only: SET TAGS is Unity Catalog, local Spark can't run it.

ALTER TABLE conformed.dim_date SET TAGS ('layer' = 'gold', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE conformed.dim_store SET TAGS ('layer' = 'gold', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE conformed.dim_item SET TAGS ('layer' = 'gold', 'source' = 'm5', 'simulated' = 'false');
