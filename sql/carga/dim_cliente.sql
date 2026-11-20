INSERT INTO dw.dim_customer
    (customer_id, customer_name, customer_type, territory_name)
SELECT customer_id, customer_name, customer_type, territory_name
FROM stage.cliente
ON CONFLICT (customer_id) DO UPDATE SET
    customer_name = EXCLUDED.customer_name,
    customer_type = EXCLUDED.customer_type,
    territory_name = EXCLUDED.territory_name;
