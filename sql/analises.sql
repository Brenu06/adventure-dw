SELECT p.product_category, SUM(f.net_amount) AS receita
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_category
ORDER BY receita DESC;
