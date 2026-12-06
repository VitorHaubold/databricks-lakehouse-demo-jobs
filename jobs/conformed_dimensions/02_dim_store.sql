CREATE TABLE IF NOT EXISTS IDENTIFIER(:conformed || '.dim_store') (
    store_id STRING COMMENT 'M5 store id, for example CA_1',
    state_id STRING COMMENT 'State of the store (CA, TX or WI)',
    state_name STRING COMMENT 'State name, for example California',
    weather_location_id STRING COMMENT 'Weather location assumed for the state'
) USING DELTA
COMMENT 'Store dimension: one row per store with its state and weather location';

INSERT OVERWRITE IDENTIFIER(:conformed || '.dim_store')
SELECT
    store_id,
    state_id,
    CASE state_id
        WHEN 'CA' THEN 'California'
        WHEN 'TX' THEN 'Texas'
        WHEN 'WI' THEN 'Wisconsin'
    END AS state_name,
    weather_location_id
FROM IDENTIFIER(:silver || '.stores');
