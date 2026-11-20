INSERT INTO dw.dim_salesperson (salesperson_id, salesperson_name)
SELECT salesperson_id, salesperson_name
FROM stage.vendedor
ON CONFLICT (salesperson_id) DO UPDATE SET
    salesperson_name = EXCLUDED.salesperson_name;
