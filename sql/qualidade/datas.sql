SELECT COUNT(*) AS fato_sem_data
FROM dw.fact_sales
WHERE order_date_key IS NULL;
