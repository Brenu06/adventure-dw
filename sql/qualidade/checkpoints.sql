SELECT COUNT(*) AS watermark_invalido
FROM dw.etl_watermark
WHERE source_name = 'sales'
  AND last_modified_at IS NULL;
