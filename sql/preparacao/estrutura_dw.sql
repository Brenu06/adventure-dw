-- Confere, sem gravar nada, se o modelo estrela e os indicadores existem no banco DW.
SELECT dw.exigir(
    to_regclass('dw.fato_venda') IS NOT NULL AND to_regclass('dw.dim_data') IS NOT NULL
    AND to_regclass('dw.vw_venda_expedida') IS NOT NULL
    AND to_regclass('dw.kpi_10_cobertura_portfolio') IS NOT NULL,
    'Estrutura do DW incompleta. Execute a DAG adventureworks_preparacao.');
