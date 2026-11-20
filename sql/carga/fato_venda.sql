INSERT INTO dw.fact_sales
    (sales_order_id, sales_order_detail_id, order_date_key,
     product_key, customer_key, salesperson_key, territory_key,
     order_qty, unit_price, unit_price_discount, gross_amount,
     discount_amount, net_amount, tax_amount, freight_amount,
     total_due, modified_at)
SELECT i.sales_order_id, i.sales_order_detail_id, d.date_key,
       p.product_key, c.customer_key, s.salesperson_key,
       t.territory_key, i.order_qty, i.unit_price, i.unit_price_discount,
       i.order_qty * i.unit_price,
       i.order_qty * i.unit_price * i.unit_price_discount,
       i.order_qty * i.unit_price * (1 - i.unit_price_discount),
       h.tax_amount, h.freight_amount, h.total_due, i.modified_at
FROM stage.item i
JOIN stage.pedido h ON h.sales_order_id = i.sales_order_id
JOIN dw.dim_date d ON d.full_date = h.order_date
JOIN dw.dim_product p ON p.product_id = i.product_id
JOIN dw.dim_customer c ON c.customer_id = h.customer_id
LEFT JOIN dw.dim_salesperson s ON s.salesperson_id = h.salesperson_id
JOIN dw.dim_territory t ON t.territory_id = COALESCE(h.territory_id, 0)
ON CONFLICT (sales_order_id, sales_order_detail_id) DO UPDATE SET
    order_date_key = EXCLUDED.order_date_key,
    product_key = EXCLUDED.product_key,
    customer_key = EXCLUDED.customer_key,
    salesperson_key = EXCLUDED.salesperson_key,
    territory_key = EXCLUDED.territory_key,
    order_qty = EXCLUDED.order_qty,
    unit_price = EXCLUDED.unit_price,
    unit_price_discount = EXCLUDED.unit_price_discount,
    gross_amount = EXCLUDED.gross_amount,
    discount_amount = EXCLUDED.discount_amount,
    net_amount = EXCLUDED.net_amount,
    tax_amount = EXCLUDED.tax_amount,
    freight_amount = EXCLUDED.freight_amount,
    total_due = EXCLUDED.total_due,
    modified_at = EXCLUDED.modified_at;

UPDATE dw.etl_watermark w
SET last_modified_at = i.ultima_modificacao,
    updated_at = CURRENT_TIMESTAMP
FROM (
    SELECT MAX(modified_at) AS ultima_modificacao
    FROM stage.item
) i
WHERE w.source_name = 'sales'
  AND i.ultima_modificacao IS NOT NULL
  AND i.ultima_modificacao > w.last_modified_at;
