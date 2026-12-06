COMMENT ON TABLE IDENTIFIER(:bronze || '.m5_sales_wide') IS 'Legacy M5 backfill as landed: one row per store and item with one string column per day, d_1184 to d_1885 (702 daily unit columns, d_1184 is 2014-04-26). The day columns are not commented one by one';

ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `id` COMMENT 'M5 series id, item_store_evaluation';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `item_id` COMMENT 'M5 item id, for example FOODS_3_090';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `dept_id` COMMENT 'M5 department id';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `cat_id` COMMENT 'M5 category id';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `store_id` COMMENT 'M5 store id, for example CA_1';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `state_id` COMMENT 'State of the store (CA, TX or WI)';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `_ingest_ts` COMMENT 'When Auto Loader read the file row into bronze';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `_source_file` COMMENT 'Full path of the landing file the row came from';
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') ALTER COLUMN `_rescued_data` COMMENT 'JSON of values Auto Loader could not fit the schema, NULL when none';

-- Databricks only: SET TAGS is Unity Catalog, local Spark can't run it.

ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_wide') SET TAGS ('layer' = 'bronze', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:bronze || '.m5_sales_feed') SET TAGS ('layer' = 'bronze', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:bronze || '.m5_calendar') SET TAGS ('layer' = 'bronze', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:bronze || '.m5_sell_prices') SET TAGS ('layer' = 'bronze', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.sales_daily') SET TAGS ('layer' = 'silver', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.item_prices_weekly') SET TAGS ('layer' = 'silver', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.calendar_days') SET TAGS ('layer' = 'silver', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.items') SET TAGS ('layer' = 'silver', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.stores') SET TAGS ('layer' = 'silver', 'source' = 'm5', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:ops || '.quarantine') SET TAGS ('layer' = 'ops', 'source' = 'pipeline', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:ops || '.dq_results') SET TAGS ('layer' = 'ops', 'source' = 'pipeline', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:ops || '.reconciliation') SET TAGS ('layer' = 'ops', 'source' = 'pipeline', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:ops || '.pipeline_runs') SET TAGS ('layer' = 'ops', 'source' = 'pipeline', 'simulated' = 'false');
