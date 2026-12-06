CREATE TABLE IF NOT EXISTS IDENTIFIER(:conformed || '.dim_item') (
    item_id STRING COMMENT 'M5 item id, for example FOODS_3_090',
    dept_id STRING COMMENT 'M5 department, for example FOODS_3',
    category_id STRING COMMENT 'M5 category, for example FOODS'
) USING DELTA
COMMENT 'Item dimension: one row per item with its department and category';

INSERT OVERWRITE IDENTIFIER(:conformed || '.dim_item')
SELECT item_id, dept_id, category_id
FROM IDENTIFIER(:silver || '.items');
