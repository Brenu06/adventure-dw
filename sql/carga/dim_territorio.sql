INSERT INTO dw.dim_territory
    (territory_id, territory_name, country_region, territory_group)
SELECT territory_id, territory_name, country_region, territory_group
FROM stage.territorio
ON CONFLICT (territory_id) DO UPDATE SET
    territory_name = EXCLUDED.territory_name,
    country_region = EXCLUDED.country_region,
    territory_group = EXCLUDED.territory_group;
