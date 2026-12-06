-- SCD Type 2 sell price per store and item.
--
-- One row is one price version: it starts on the Monday-or-Saturday week_start of a week whose
-- price differs from the previous week, and it ends where the next version starts (exclusive).
-- The open version ends on 9999-12-31 and is_current is true.
--
-- The versions are rebuilt from the whole of silver.item_prices_weekly on every run (LAG finds
-- the change points, LEAD closes each one). The MERGE then writes only the versions that are new
-- or whose end date moved, and deletes a version that the rebuild no longer produces. The same
-- silver therefore changes nothing. A week that arrives late is just another row of that history,
-- so it splits or extends the versions around it instead of being appended at the end.

CREATE TABLE IF NOT EXISTS IDENTIFIER(:conformed || '.dim_item_price') (
    price_version_sk BIGINT COMMENT 'Surrogate key: hash of store, item and effective_from',
    store_id STRING NOT NULL COMMENT 'M5 store id, for example CA_1',
    item_id STRING NOT NULL COMMENT 'M5 item id, for example FOODS_3_090',
    sell_price DECIMAL(10, 2) COMMENT 'Sell price in US dollars while this version is in effect',
    effective_from DATE NOT NULL COMMENT 'First day this price applies (the week_start of the change)',
    effective_to DATE NOT NULL COMMENT 'First day this price no longer applies; 9999-12-31 while current',
    is_current BOOLEAN NOT NULL COMMENT 'TRUE for the open version of this store and item',
    row_hash BIGINT COMMENT 'Hash of the version columns; the MERGE updates a row only when this changes'
) USING DELTA
COMMENT 'SCD Type 2 sell price per store and item, one row per version; rebuilt from the weekly prices';

MERGE INTO IDENTIFIER(:conformed || '.dim_item_price') AS d
USING (
    WITH priced AS (
        -- One row per store, item and week. A duplicate week keeps the higher price, so the
        -- result does not depend on which copy arrived last.
        SELECT store_id, item_id, week_start_date, sell_price
        FROM (
            SELECT
                store_id,
                item_id,
                week_start_date,
                sell_price,
                row_number() OVER (
                    PARTITION BY store_id, item_id, week_start_date
                    ORDER BY sell_price DESC
                ) AS _rn
            FROM IDENTIFIER(:silver || '.item_prices_weekly')
            WHERE week_start_date IS NOT NULL AND sell_price IS NOT NULL
        )
        WHERE _rn = 1
    ),
    changes AS (
        -- A week is a new version only when its price differs from the previous week.
        SELECT store_id, item_id, sell_price, week_start_date AS effective_from
        FROM (
            SELECT
                store_id,
                item_id,
                sell_price,
                week_start_date,
                lag(sell_price) OVER (
                    PARTITION BY store_id, item_id
                    ORDER BY week_start_date
                ) AS previous_price
            FROM priced
        )
        WHERE previous_price IS NULL OR sell_price <> previous_price
    ),
    versions AS (
        SELECT
            xxhash64(store_id, item_id, cast(effective_from AS STRING)) AS price_version_sk,
            store_id,
            item_id,
            sell_price,
            effective_from,
            coalesce(
                lead(effective_from) OVER (
                    PARTITION BY store_id, item_id
                    ORDER BY effective_from
                ),
                DATE '9999-12-31'
            ) AS effective_to,
            lead(effective_from) OVER (
                PARTITION BY store_id, item_id
                ORDER BY effective_from
            ) IS NULL AS is_current
        FROM changes
    )
    SELECT
        price_version_sk,
        store_id,
        item_id,
        sell_price,
        effective_from,
        effective_to,
        is_current,
        xxhash64(
            store_id,
            item_id,
            cast(sell_price AS STRING),
            cast(effective_from AS STRING),
            cast(effective_to AS STRING),
            cast(is_current AS STRING)
        ) AS row_hash
    FROM versions
) AS v
ON d.store_id = v.store_id AND d.item_id = v.item_id AND d.effective_from = v.effective_from
WHEN MATCHED AND d.row_hash <> v.row_hash THEN UPDATE SET
    d.price_version_sk = v.price_version_sk,
    d.sell_price = v.sell_price,
    d.effective_to = v.effective_to,
    d.is_current = v.is_current,
    d.row_hash = v.row_hash
WHEN NOT MATCHED THEN INSERT (
    price_version_sk, store_id, item_id, sell_price, effective_from, effective_to, is_current, row_hash
) VALUES (
    v.price_version_sk, v.store_id, v.item_id, v.sell_price, v.effective_from, v.effective_to,
    v.is_current, v.row_hash
)
WHEN NOT MATCHED BY SOURCE THEN DELETE;
