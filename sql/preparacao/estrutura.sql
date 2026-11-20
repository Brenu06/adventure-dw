SELECT to_regclass('dw.fact_sales') AS fato,
       to_regclass('dw.dim_product') AS dim_produto,
       to_regclass('dw.dim_customer') AS dim_cliente,
       to_regclass('dw.dim_territory') AS dim_territorio,
       to_regclass('stage.item') AS stage_item;
