-- Weekly demand per store and item, with the windows a buyer actually asks for.
--
-- Rows are one Walmart week (from dim_date). A week inside a series that has no sales is stored
-- as 0 units, so a ROWS frame means that many weeks and not "that many observed rows". The four
-- measures:
--   units_4w_avg       average of this week and the three before it (ROWS, so a gap counts as 0)
--   units_wow_change   this week minus last week; NULL on the first week of the series
--   demand_rank_in_store  1 is the most units in that store that week; a tie shares the rank
--   is_latest_week     the newest week of the series. week_start decides it; wm_yr_wk is only
--                      the tie-break, so two weeks that shared a start date cannot swap places
--                      between runs.

CREATE TABLE IF NOT EXISTS IDENTIFIER(:gold || '.fact_item_demand_weekly') (
    store_id STRING COMMENT 'M5 store id',
    item_id STRING COMMENT 'M5 item id',
    wm_yr_wk INT COMMENT 'Walmart week id',
    week_start DATE COMMENT 'First calendar day of the Walmart week',
    units INT COMMENT 'Units sold that week; 0 when the series has no sales in the week',
    units_4w_avg DOUBLE COMMENT 'Average units over this week and up to three preceding weeks',
    units_wow_change INT COMMENT 'units minus the previous week; NULL on the first week of the series',
    demand_rank_in_store INT COMMENT 'Rank of units among items in the store that week; ties share a rank',
    is_latest_week BOOLEAN COMMENT 'TRUE on the newest week of this store and item'
) USING DELTA
COMMENT 'Weekly units per store and item, with a 4-week average, week-on-week change and a rank in the store';

INSERT OVERWRITE IDENTIFIER(:gold || '.fact_item_demand_weekly')
WITH weeks AS (
    SELECT wm_yr_wk, min(calendar_date) AS week_start
    FROM IDENTIFIER(:conformed || '.dim_date')
    GROUP BY wm_yr_wk
),
sold AS (
    SELECT s.store_id, s.item_id, d.wm_yr_wk, sum(s.units_sold) AS units
    FROM IDENTIFIER(:silver || '.sales_daily') AS s
    JOIN IDENTIFIER(:conformed || '.dim_date') AS d
        ON s.sales_date = d.calendar_date
    GROUP BY s.store_id, s.item_id, d.wm_yr_wk
),
bounds AS (
    SELECT store_id, item_id, min(wm_yr_wk) AS first_week, max(wm_yr_wk) AS last_week
    FROM sold
    GROUP BY store_id, item_id
),
spine AS (
    -- Every week of dim_date from the series' first sale through its last, including the gaps.
    SELECT b.store_id, b.item_id, w.wm_yr_wk, w.week_start, coalesce(sold.units, 0) AS units
    FROM bounds AS b
    JOIN weeks AS w
        ON w.wm_yr_wk BETWEEN b.first_week AND b.last_week
    LEFT JOIN sold
        ON sold.store_id = b.store_id
        AND sold.item_id = b.item_id
        AND sold.wm_yr_wk = w.wm_yr_wk
)
SELECT
    store_id,
    item_id,
    wm_yr_wk,
    week_start,
    units,
    avg(units) OVER (
        PARTITION BY store_id, item_id
        ORDER BY week_start
        ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
    ) AS units_4w_avg,
    units - lag(units) OVER (
        PARTITION BY store_id, item_id
        ORDER BY week_start
    ) AS units_wow_change,
    dense_rank() OVER (
        PARTITION BY store_id, week_start
        ORDER BY units DESC
    ) AS demand_rank_in_store,
    row_number() OVER (
        PARTITION BY store_id, item_id
        ORDER BY week_start DESC, wm_yr_wk DESC
    ) = 1 AS is_latest_week
FROM spine;
