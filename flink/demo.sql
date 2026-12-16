-- Run once, only if the dedicated topic is absent.
CREATE TABLE inventory_events (
    `key` BYTES,
    `val` BYTES
)
DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH (
    'key.format' = 'raw',
    'value.format' = 'raw',
    'changelog.mode' = 'append'
);

-- Run separately. Leave this statement running through all five steps.
WITH decoded AS (
    SELECT CAST(`key` AS STRING) AS inventory_key,
           CAST(`val` AS STRING) AS payload
    FROM inventory_events /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
), movements AS (
    SELECT inventory_key,
           JSON_VALUE(payload, '$.store_id' NULL ON ERROR) AS store_id,
           JSON_VALUE(payload, '$.product_id' NULL ON ERROR) AS product_id,
           JSON_VALUE(payload, '$.event_type' NULL ON ERROR) AS kind,
           TRY_CAST(JSON_VALUE(payload, '$.quantity' NULL ON ERROR) AS BIGINT) AS qty
    FROM decoded
), balances AS (
    SELECT store_id, product_id,
           SUM(CASE WHEN kind = 'PURCHASE' THEN -qty ELSE qty END) AS remaining_inventory
    FROM movements
    WHERE inventory_key = CONCAT(store_id, '|', product_id)
      AND kind IN ('INITIAL', 'PURCHASE', 'DELIVERY') AND qty > 0
    GROUP BY store_id, product_id
)
SELECT store_id, product_id, remaining_inventory,
       remaining_inventory < 10 AS low_stock
FROM balances;
