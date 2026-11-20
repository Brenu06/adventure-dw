SELECT COUNT(*) AS linhas_sem_cabecalho
FROM dw.fact_sales f
LEFT JOIN dw.dim_date d ON d.date_key = f.order_date_key
WHERE d.date_key IS NULL;
