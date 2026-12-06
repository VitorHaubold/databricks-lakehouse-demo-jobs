COMMENT ON TABLE IDENTIFIER(:bronze || '.open_meteo_daily') IS 'Open-Meteo archive API responses as landed: one row per file, with the daily values as arrays';

ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `latitude` COMMENT 'Latitude of the weather location';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `longitude` COMMENT 'Longitude of the weather location';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `timezone` COMMENT 'Time zone of the weather location';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `daily` COMMENT 'Struct of arrays: time, temperature_2m_max, temperature_2m_min and precipitation_sum, one entry per day';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `location_id` COMMENT 'Weather location id, taken from the landing folder name';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `_ingest_ts` COMMENT 'When Auto Loader read the file row into bronze';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `_source_file` COMMENT 'Full path of the landing file the row came from';
ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') ALTER COLUMN `_rescued_data` COMMENT 'JSON of values Auto Loader could not fit the schema, NULL when none';

-- Databricks only: SET TAGS is Unity Catalog, local Spark can't run it.

ALTER TABLE IDENTIFIER(:bronze || '.open_meteo_daily') SET TAGS ('layer' = 'bronze', 'source' = 'open_meteo', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:silver || '.weather_daily') SET TAGS ('layer' = 'silver', 'source' = 'open_meteo', 'simulated' = 'false');
ALTER TABLE IDENTIFIER(:ops || '.ingest_watermarks') SET TAGS ('layer' = 'ops', 'source' = 'pipeline', 'simulated' = 'false');
