CREATE OR REPLACE VIEW dw.kpi_receita_liquida_mensal AS
SELECT d.year, d.month, d.month_name, SUM(f.net_amount) AS receita_liquida
FROM dw.fact_sales f JOIN dw.dim_date d ON d.date_key = f.order_date_key
GROUP BY d.year, d.month, d.month_name;

CREATE OR REPLACE VIEW dw.kpi_ticket_medio AS
SELECT AVG(total_pedido) AS ticket_medio
FROM (SELECT sales_order_id, MAX(total_due) AS total_pedido
      FROM dw.fact_sales GROUP BY sales_order_id) pedidos;

CREATE OR REPLACE VIEW dw.kpi_pedidos_por_territorio AS
SELECT t.territory_name, COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
FROM dw.fact_sales f JOIN dw.dim_territory t ON t.territory_key = f.territory_key
GROUP BY t.territory_name;

CREATE OR REPLACE VIEW dw.kpi_margem_por_categoria AS
SELECT p.product_category,
       SUM(f.net_amount - f.order_qty * p.standard_cost) AS margem_estimada
FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_category;

CREATE OR REPLACE VIEW dw.kpi_desconto_medio_por_produto AS
SELECT p.product_name, AVG(f.unit_price_discount) AS desconto_medio
FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name;

CREATE OR REPLACE VIEW dw.kpi_unidades_por_produto AS
SELECT p.product_name, SUM(f.order_qty) AS unidades_vendidas
FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name;

CREATE OR REPLACE VIEW dw.kpi_participacao_por_categoria AS
SELECT p.product_category, SUM(f.net_amount) AS receita_categoria,
       100.0 * SUM(f.net_amount) / NULLIF(SUM(SUM(f.net_amount)) OVER (), 0)
           AS participacao_percentual
FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_category;

CREATE OR REPLACE VIEW dw.kpi_crescimento_mensal AS
WITH mensal AS (
    SELECT d.year, d.month, SUM(f.net_amount) AS receita
    FROM dw.fact_sales f JOIN dw.dim_date d ON d.date_key = f.order_date_key
    GROUP BY d.year, d.month
)
SELECT year, month, receita,
       receita - LAG(receita) OVER (ORDER BY year, month) AS variacao_absoluta,
       100.0 * (receita / NULLIF(LAG(receita) OVER (ORDER BY year, month), 0) - 1)
           AS crescimento_percentual
FROM mensal;

CREATE OR REPLACE VIEW dw.kpi_receita_por_vendedor AS
SELECT COALESCE(s.salesperson_name, 'Sem vendedor') AS vendedor,
       SUM(f.net_amount) AS receita
FROM dw.fact_sales f
LEFT JOIN dw.dim_salesperson s ON s.salesperson_key = f.salesperson_key
GROUP BY s.salesperson_name;

CREATE OR REPLACE VIEW dw.kpi_taxa_de_desconto AS
SELECT 100.0 * SUM(discount_amount) / NULLIF(SUM(gross_amount), 0)
           AS taxa_desconto_percentual
FROM dw.fact_sales;
