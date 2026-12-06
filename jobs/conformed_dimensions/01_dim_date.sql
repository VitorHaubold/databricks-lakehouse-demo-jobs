CREATE TABLE IF NOT EXISTS IDENTIFIER(:conformed || '.dim_date') (
    date_key INT COMMENT 'Day as a number yyyymmdd, for example 20160424',
    calendar_date DATE COMMENT 'Calendar day',
    day_name STRING COMMENT 'Weekday name, for example Sunday',
    day_of_week INT COMMENT 'Day of the week, 1 = Sunday to 7 = Saturday',
    is_weekend BOOLEAN COMMENT 'TRUE on Saturday and Sunday',
    week_of_year INT COMMENT 'Week of the year, 1 to 53 (ISO rules)',
    wm_yr_wk INT COMMENT 'Walmart week id the day belongs to; joins to the weekly prices',
    month INT COMMENT 'Month number, 1 to 12',
    year INT COMMENT 'Calendar year',
    event_name STRING COMMENT 'First event of the day, if any',
    event_type STRING COMMENT 'Type of the first event (Sporting, Cultural, ...)',
    is_snap_ca BOOLEAN COMMENT 'TRUE when SNAP purchases are allowed in California',
    is_snap_tx BOOLEAN COMMENT 'TRUE when SNAP purchases are allowed in Texas',
    is_snap_wi BOOLEAN COMMENT 'TRUE when SNAP purchases are allowed in Wisconsin'
) USING DELTA
COMMENT 'Date dimension: one row per calendar day with weekday, week, month, events and SNAP flags';

INSERT OVERWRITE IDENTIFIER(:conformed || '.dim_date')
SELECT
    CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
    calendar_date,
    day_name,
    dayofweek(calendar_date) AS day_of_week,
    dayofweek(calendar_date) IN (1, 7) AS is_weekend,
    weekofyear(calendar_date) AS week_of_year,
    wm_yr_wk,
    month(calendar_date) AS month,
    year(calendar_date) AS year,
    event_name_1 AS event_name,
    event_type_1 AS event_type,
    is_snap_ca,
    is_snap_tx,
    is_snap_wi
FROM IDENTIFIER(:silver || '.calendar_days');
