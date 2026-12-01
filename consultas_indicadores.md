-- KPI 01 - Margem bruta estimada
SELECT round(custo_estimado_um, 2) AS custo_estimado,
       round(margem_bruta_um, 2)   AS margem_bruta,
       round(margem_bruta_pct, 2)  AS margem_pct
FROM dw.kpi_01_margem_bruta;

-- KPI 02 - Variação anual (YoY) e acumulado no ano
SELECT ano,
       mes,
       round(receita_um, 2)               AS receita,
       round(receita_acumulada_ano_um, 2) AS acumulado_ano,
       round(receita_ano_anterior_um, 2)  AS receita_ano_anterior,
       round(variacao_anual_pct, 2)       AS variacao_anual_pct
FROM dw.kpi_02_variacao_anual
ORDER BY ano, mes;

-- KPI 03 - Receita por território
SELECT grupo,
       territorio,
       pais_codigo,
       round(receita_um, 2)       AS receita,
       pedidos,
       round(participacao_pct, 2) AS participacao_pct
FROM dw.kpi_03_receita_por_territorio
ORDER BY receita_um DESC;

-- KPI 04 - Ranking de vendedores
SELECT posicao,
       vendedor,
       round(receita_um, 2)       AS receita,
       pedidos,
       clientes_atendidos,
       round(participacao_pct, 2) AS participacao_pct
FROM dw.kpi_04_ranking_vendedores
ORDER BY posicao, vendedor;

-- KPI 05 - Top 10 produtos por receita
SELECT posicao,
       produto,
       categoria,
       round(receita_um, 2)       AS receita,
       round(margem_pct, 2)       AS margem_pct,
       round(participacao_pct, 2) AS participacao_pct
FROM dw.kpi_05_top_produtos
ORDER BY posicao, produto;

-- KPI 06 - Concentração de receita (Pareto: 20% maiores clientes)
SELECT clientes_top_20pct,
       round(receita_top_20pct_um, 2)   AS receita_top_20pct,
       round(participacao_top_20pct, 2) AS participacao_top_20pct
FROM dw.kpi_06_concentracao_clientes;

-- KPI 07 - Taxa de recompra
SELECT clientes_recorrentes,
       round(taxa_recompra_pct, 2)   AS taxa_recompra_pct,
       round(pedidos_por_cliente, 2) AS pedidos_por_cliente
FROM dw.kpi_07_recompra;

-- KPI 08 - Tamanho do pedido por canal
SELECT canal,
       round(itens_por_pedido, 2)    AS itens_por_pedido,
       round(unidades_por_pedido, 2) AS unidades_por_pedido,
       maior_pedido_itens
FROM dw.kpi_08_tamanho_pedido
ORDER BY canal;

-- KPI 09 - Prazo de envio por canal (dias)
SELECT canal,
       pedidos_enviados,
       round(prazo_medio_dias, 2) AS prazo_medio_dias,
       prazo_minimo_dias,
       prazo_maximo_dias
FROM dw.kpi_09_prazo_envio
ORDER BY canal;

-- KPI 10 - Cobertura do portfólio
SELECT categoria,
       produtos_catalogo,
       produtos_vendidos,
       round(cobertura_pct, 2) AS cobertura_pct
FROM dw.kpi_10_cobertura_portfolio
ORDER BY categoria;
