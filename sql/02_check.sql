\set ON_ERROR_STOP on
SELECT source_file, count(*) AS rows, min(id), max(id), sum(sale_quantity) AS units,
       sum(sale_total_price) AS revenue
FROM star.fact_sales GROUP BY source_file ORDER BY source_file;

SELECT kafka_topic, kafka_partition, min(kafka_offset), max(kafka_offset),
       count(DISTINCT kafka_offset) AS offsets, count(DISTINCT id) AS local_ids
FROM star.fact_sales GROUP BY kafka_topic, kafka_partition;

SELECT 'fact' AS stage, count(*) AS rows, count(DISTINCT (source_file,id)) AS keys,
       sum(sale_quantity) AS units, sum(sale_total_price) AS revenue FROM star.fact_sales
UNION ALL
SELECT 'join', count(*), count(DISTINCT (source_file,id)), sum(sale_quantity), sum(sale_total_price)
FROM star.restored;

DO $$
BEGIN
    IF (SELECT count(*) FROM star.fact_sales) <> 10000 OR
       (SELECT count(*) FROM star.restored) <> 10000 OR
       (SELECT count(DISTINCT (source_file,id)) FROM star.restored) <> 10000 OR
       (SELECT sum(sale_quantity) FROM star.restored) <> 54623 OR
       (SELECT sum(sale_total_price) FROM star.restored) <> 2529852.12 OR
       (SELECT count(*) FROM star.dim_product) <> 3233 OR
       (SELECT count(*) FROM star.dim_date) <> 364 THEN
        RAISE EXCEPTION 'Не сошлись данные звезды';
    END IF;
END $$;
