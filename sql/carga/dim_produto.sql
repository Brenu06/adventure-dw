INSERT INTO dw.dim_product
    (product_id, product_name, product_number, color, product_subcategory,
     product_category, standard_cost, list_price, size, weight, is_active)
SELECT product_id, product_name, product_number, color, product_subcategory,
       product_category, standard_cost, list_price, size, weight, is_active
FROM stage.produto
ON CONFLICT (product_id) DO UPDATE SET
    product_name = EXCLUDED.product_name,
    product_number = EXCLUDED.product_number,
    color = EXCLUDED.color,
    product_subcategory = EXCLUDED.product_subcategory,
    product_category = EXCLUDED.product_category,
    standard_cost = EXCLUDED.standard_cost,
    list_price = EXCLUDED.list_price,
    size = EXCLUDED.size,
    weight = EXCLUDED.weight,
    is_active = EXCLUDED.is_active;
