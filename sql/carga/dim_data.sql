INSERT INTO dw.dim_date
    (date_key, full_date, year, quarter, month, month_name,
     day, day_of_week, day_name, is_weekend)
SELECT
    EXTRACT(YEAR FROM d)::integer * 10000
        + EXTRACT(MONTH FROM d)::integer * 100
        + EXTRACT(DAY FROM d)::integer,
    d,
    EXTRACT(YEAR FROM d)::smallint,
    EXTRACT(QUARTER FROM d)::smallint,
    EXTRACT(MONTH FROM d)::smallint,
    TO_CHAR(d, 'Month'),
    EXTRACT(DAY FROM d)::smallint,
    EXTRACT(ISODOW FROM d)::smallint,
    TO_CHAR(d, 'Day'),
    EXTRACT(ISODOW FROM d) >= 6
FROM (
    SELECT DISTINCT order_date AS d
    FROM stage.pedido
) datas
ON CONFLICT (date_key) DO NOTHING;
