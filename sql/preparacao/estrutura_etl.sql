-- Confere, sem gravar nada, se a stage e o controle existem no banco ETL.
SELECT etl.exigir(
    to_regclass('stage.lote') IS NOT NULL AND to_regclass('stage.item') IS NOT NULL
    AND to_regclass('etl.controle') IS NOT NULL AND to_regclass('etl.carga') IS NOT NULL,
    'Estrutura do ETL incompleta. Execute a DAG adventureworks_preparacao.');
