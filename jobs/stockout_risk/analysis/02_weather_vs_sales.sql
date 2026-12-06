-- Do rainy days sell differently from dry days? Average units per series and day, by state.
-- A rainy day has at least 1 mm of precipitation in the state's weather location.
SELECT
    st.state_id,
    IF(w.precipitation_mm >= 1, 'rainy', 'dry') AS weather,
    count(DISTINCT s.date_key) AS days,
    round(avg(s.units_sold), 3) AS avg_units_per_series_day
-- Both schemas are in the gold catalog: stockout_risk is this mart, sample_retail holds the
-- conformed dimensions (the domain schema).
FROM stockout_risk.fact_sales_daily AS s
JOIN sample_retail.dim_store AS st
    ON s.store_id = st.store_id
JOIN stockout_risk.fact_weather_daily AS w
    ON s.date_key = w.date_key AND st.state_id = w.state_id
GROUP BY st.state_id, IF(w.precipitation_mm >= 1, 'rainy', 'dry')
ORDER BY st.state_id, weather;
