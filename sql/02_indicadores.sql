-- Os indicadores usam somente o esquema estrela e podem ser executados após a carga.

-- 1. Receita líquida por mês.
SELECT d.year, d.month, d.month_name, SUM(f.net_amount) AS receita_liquida
FROM dw.fact_sales f
JOIN dw.dim_date d ON d.date_key = f.order_date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;

-- 2. Ticket médio por pedido.
SELECT AVG(total_pedido) AS ticket_medio
FROM (
    SELECT sales_order_id, MAX(total_due) AS total_pedido
    FROM dw.fact_sales
    GROUP BY sales_order_id
) pedidos;

-- 3. Quantidade de pedidos por território.
SELECT t.territory_name, COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
FROM dw.fact_sales f
JOIN dw.dim_territory t ON t.territory_key = f.territory_key
GROUP BY t.territory_name
ORDER BY quantidade_pedidos DESC;

-- 4. Margem estimada por categoria.
SELECT p.product_category,
       SUM(f.net_amount - (f.order_qty * p.standard_cost)) AS margem_estimada
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_category
ORDER BY margem_estimada DESC;

-- 5. Desconto médio por produto.
SELECT p.product_name,
       AVG(f.unit_price_discount) AS desconto_medio
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name
ORDER BY desconto_medio DESC;

-- 6. Produtos mais vendidos em quantidade.
SELECT p.product_name, SUM(f.order_qty) AS unidades_vendidas
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name
ORDER BY unidades_vendidas DESC
LIMIT 10;

-- 7. Participação da receita por categoria.
SELECT p.product_category,
       SUM(f.net_amount) AS receita_categoria,
       100 * SUM(f.net_amount) / NULLIF(SUM(SUM(f.net_amount)) OVER (), 0) AS participacao_percentual
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_category
ORDER BY receita_categoria DESC;

-- 8. Crescimento mensal da receita.
WITH mensal AS (
    SELECT d.year, d.month, SUM(f.net_amount) AS receita
    FROM dw.fact_sales f
    JOIN dw.dim_date d ON d.date_key = f.order_date_key
    GROUP BY d.year, d.month
)
SELECT year, month, receita,
       receita - LAG(receita) OVER (ORDER BY year, month) AS variacao_absoluta,
       100 * (receita / NULLIF(LAG(receita) OVER (ORDER BY year, month), 0) - 1)
           AS crescimento_percentual
FROM mensal
ORDER BY year, month;

-- 9. Receita por vendedor.
SELECT COALESCE(s.salesperson_name, 'Sem vendedor') AS vendedor,
       SUM(f.net_amount) AS receita
FROM dw.fact_sales f
LEFT JOIN dw.dim_salesperson s ON s.salesperson_key = f.salesperson_key
GROUP BY s.salesperson_name
ORDER BY receita DESC;

-- 10. Taxa de desconto sobre a receita bruta.
SELECT 100 * SUM(discount_amount) / NULLIF(SUM(gross_amount), 0)
           AS taxa_desconto_percentual
FROM dw.fact_sales;
