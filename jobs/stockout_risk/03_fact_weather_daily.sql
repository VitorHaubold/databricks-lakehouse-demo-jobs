CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_weather_daily') (
    date_key INT COMMENT 'Day of the observation as yyyymmdd; joins to dim_date',
    state_id STRING COMMENT 'State the weather location stands for (CA, TX or WI)',
    temp_max_c DOUBLE COMMENT 'Daily maximum temperature at 2 m, degrees Celsius',
    temp_min_c DOUBLE COMMENT 'Daily minimum temperature at 2 m, degrees Celsius',
    precipitation_mm DOUBLE COMMENT 'Daily precipitation sum, millimetres'
) USING DELTA
CLUSTER BY (state_id)
COMMENT 'Daily weather per state from the Open-Meteo archive API, one location per state';

INSERT OVERWRITE IDENTIFIER(:gold || '.fact_weather_daily')
SELECT
    CAST(date_format(weather_date, 'yyyyMMdd') AS INT) AS date_key,
    state_id,
    temp_max_c,
    temp_min_c,
    precipitation_mm
FROM IDENTIFIER(:silver || '.weather_daily');
