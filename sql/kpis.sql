CREATE OR REPLACE VIEW dw.vw_venda_expedida AS
SELECT f.pedido_id, f.item_id,
       f.produto_sk, f.cliente_sk, f.territorio_sk, f.vendedor_sk, f.canal_sk,
       f.quantidade, f.receita_liquida,
       f.quantidade * p.custo_padrao AS custo_estimado,
       dp.data AS data_pedido, dp.ano, dp.trimestre, dp.mes, dp.dia_semana_iso,
       de.data AS data_envio
FROM dw.fato_venda f
JOIN dw.dim_produto p ON p.produto_sk = f.produto_sk
JOIN dw.dim_data dp ON dp.data_sk = f.data_pedido_sk
LEFT JOIN dw.dim_data de ON de.data_sk = f.data_envio_sk
WHERE f.status = 5;

CREATE OR REPLACE VIEW dw.kpi_01_margem_bruta AS
SELECT COALESCE(SUM(custo_estimado), 0) AS custo_estimado_um,
       COALESCE(SUM(receita_liquida - custo_estimado), 0) AS margem_bruta_um,
       100.0 * SUM(receita_liquida - custo_estimado) / NULLIF(SUM(receita_liquida), 0) AS margem_bruta_pct
FROM dw.vw_venda_expedida;

CREATE OR REPLACE VIEW dw.kpi_02_variacao_anual AS
WITH canais AS (
    SELECT canal_sk, MIN(data_pedido) AS primeira, MAX(data_pedido) AS ultima
    FROM dw.vw_venda_expedida
    GROUP BY canal_sk
), limites AS (
    SELECT date_trunc('month', MIN(primeira))::date AS mes_inicial,
           MIN(primeira) AS primeira_data,
           date_trunc('month', MAX(ultima))::date AS mes_final,
           MAX(ultima) AS ultima_data,
           MIN(date_trunc('month', ultima))::date AS ultimo_mes_todos_canais
    FROM canais
), periodo AS (
    SELECT CASE WHEN primeira_data = mes_inicial THEN mes_inicial
                ELSE (mes_inicial + interval '1 month')::date END AS inicio,
           LEAST(CASE WHEN ultima_data = (mes_final + interval '1 month' - interval '1 day')::date
                      THEN mes_final ELSE (mes_final - interval '1 month')::date END,
                 ultimo_mes_todos_canais) AS fim
    FROM limites
), mensal AS (
    SELECT v.ano, v.mes, SUM(v.receita_liquida) AS receita
    FROM dw.vw_venda_expedida v
    CROSS JOIN periodo p
    WHERE make_date(v.ano, v.mes, 1) BETWEEN p.inicio AND p.fim
    GROUP BY v.ano, v.mes
)
SELECT m.ano, m.mes,
       m.receita AS receita_um,
       SUM(m.receita) OVER (PARTITION BY m.ano ORDER BY m.mes) AS receita_acumulada_ano_um,
       a.receita AS receita_ano_anterior_um,
       100.0 * (m.receita - a.receita) / NULLIF(a.receita, 0) AS variacao_anual_pct
FROM mensal m
LEFT JOIN mensal a ON a.ano = m.ano - 1 AND a.mes = m.mes;

CREATE OR REPLACE VIEW dw.kpi_03_receita_por_territorio AS
SELECT t.grupo, t.nome AS territorio, t.pais_codigo,
       SUM(v.receita_liquida) AS receita_um,
       COUNT(DISTINCT v.pedido_id) AS pedidos,
       100.0 * SUM(v.receita_liquida) / NULLIF(SUM(SUM(v.receita_liquida)) OVER (), 0) AS participacao_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_territorio t ON t.territorio_sk = v.territorio_sk
GROUP BY t.territorio_sk, t.grupo, t.nome, t.pais_codigo;

CREATE OR REPLACE VIEW dw.kpi_04_ranking_vendedores AS
SELECT RANK() OVER (ORDER BY SUM(v.receita_liquida) DESC) AS posicao,
       vd.nome AS vendedor,
       SUM(v.receita_liquida) AS receita_um,
       COUNT(DISTINCT v.pedido_id) AS pedidos,
       COUNT(DISTINCT v.cliente_sk) AS clientes_atendidos,
       100.0 * SUM(v.receita_liquida) / NULLIF(SUM(SUM(v.receita_liquida)) OVER (), 0) AS participacao_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_vendedor vd ON vd.vendedor_sk = v.vendedor_sk
WHERE v.vendedor_sk <> 0
GROUP BY vd.vendedor_sk, vd.nome;

CREATE OR REPLACE VIEW dw.kpi_05_top_produtos AS
WITH produtos AS (
    SELECT p.nome AS produto, p.categoria,
           SUM(v.receita_liquida) AS receita_um,
           100.0 * SUM(v.receita_liquida - v.custo_estimado) / NULLIF(SUM(v.receita_liquida), 0) AS margem_pct,
           100.0 * SUM(v.receita_liquida) / NULLIF(SUM(SUM(v.receita_liquida)) OVER (), 0) AS participacao_pct,
           RANK() OVER (ORDER BY SUM(v.receita_liquida) DESC) AS posicao
    FROM dw.vw_venda_expedida v
    JOIN dw.dim_produto p ON p.produto_sk = v.produto_sk
    GROUP BY p.produto_sk, p.nome, p.categoria
)
SELECT posicao, produto, categoria, receita_um, margem_pct, participacao_pct
FROM produtos
WHERE posicao <= 10;

CREATE OR REPLACE VIEW dw.kpi_06_concentracao_clientes AS
WITH por_cliente AS (
    SELECT cliente_sk, SUM(receita_liquida) AS receita
    FROM dw.vw_venda_expedida
    GROUP BY cliente_sk
), faixas AS (
    SELECT receita, NTILE(5) OVER (ORDER BY receita DESC) AS quintil
    FROM por_cliente
)
SELECT COUNT(*) FILTER (WHERE quintil = 1) AS clientes_top_20pct,
       SUM(receita) FILTER (WHERE quintil = 1) AS receita_top_20pct_um,
       100.0 * SUM(receita) FILTER (WHERE quintil = 1) / NULLIF(SUM(receita), 0) AS participacao_top_20pct
FROM faixas;

CREATE OR REPLACE VIEW dw.kpi_07_recompra AS
WITH por_cliente AS (
    SELECT cliente_sk, COUNT(DISTINCT pedido_id) AS pedidos
    FROM dw.vw_venda_expedida
    GROUP BY cliente_sk
)
SELECT COUNT(*) FILTER (WHERE pedidos >= 2) AS clientes_recorrentes,
       100.0 * COUNT(*) FILTER (WHERE pedidos >= 2) / NULLIF(COUNT(*), 0) AS taxa_recompra_pct,
       AVG(pedidos) AS pedidos_por_cliente
FROM por_cliente;

CREATE OR REPLACE VIEW dw.kpi_08_tamanho_pedido AS
WITH pedidos AS (
    SELECT pedido_id, canal_sk, COUNT(*) AS itens, SUM(quantidade) AS unidades
    FROM dw.vw_venda_expedida
    GROUP BY pedido_id, canal_sk
)
SELECT COALESCE(c.nome, 'Total') AS canal,
       AVG(p.itens) AS itens_por_pedido,
       AVG(p.unidades) AS unidades_por_pedido,
       MAX(p.itens) AS maior_pedido_itens
FROM pedidos p
JOIN dw.dim_canal c ON c.canal_sk = p.canal_sk
GROUP BY ROLLUP (c.nome);

CREATE OR REPLACE VIEW dw.kpi_09_prazo_envio AS
WITH pedidos AS (
    SELECT DISTINCT pedido_id, canal_sk, data_envio - data_pedido AS dias
    FROM dw.vw_venda_expedida
    WHERE data_envio IS NOT NULL
)
SELECT COALESCE(c.nome, 'Total') AS canal,
       COUNT(*) AS pedidos_enviados,
       AVG(p.dias) AS prazo_medio_dias,
       MIN(p.dias) AS prazo_minimo_dias,
       MAX(p.dias) AS prazo_maximo_dias
FROM pedidos p
JOIN dw.dim_canal c ON c.canal_sk = p.canal_sk
GROUP BY ROLLUP (c.nome);

CREATE OR REPLACE VIEW dw.kpi_10_cobertura_portfolio AS
WITH vendidos AS (
    SELECT DISTINCT produto_sk FROM dw.vw_venda_expedida
)
SELECT COALESCE(p.categoria, 'Total') AS categoria,
       COUNT(*) AS produtos_catalogo,
       COUNT(v.produto_sk) AS produtos_vendidos,
       100.0 * COUNT(v.produto_sk) / NULLIF(COUNT(*), 0) AS cobertura_pct
FROM dw.dim_produto p
LEFT JOIN vendidos v ON v.produto_sk = p.produto_sk
WHERE p.ativo_origem AND NOT p.inferido AND p.categoria <> 'Sem categoria'
GROUP BY ROLLUP (p.categoria);
