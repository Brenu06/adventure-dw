SELECT p.categoria, p.subcategoria,
       SUM(v.receita_liquida) AS receita,
       SUM(v.receita_liquida - v.custo_estimado) AS margem,
       ROUND(100 * SUM(v.receita_liquida - v.custo_estimado) / NULLIF(SUM(v.receita_liquida), 0), 1) AS margem_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_produto p ON p.produto_sk = v.produto_sk
GROUP BY p.categoria, p.subcategoria
ORDER BY margem DESC;

SELECT c.tipo,
       COUNT(DISTINCT v.cliente_sk) AS clientes,
       SUM(v.receita_liquida) AS receita,
       SUM(v.receita_liquida) / NULLIF(COUNT(DISTINCT v.cliente_sk), 0) AS receita_por_cliente,
       ROUND(100 * SUM(v.receita_liquida - v.custo_estimado) / NULLIF(SUM(v.receita_liquida), 0), 1) AS margem_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_cliente c ON c.cliente_sk = v.cliente_sk
GROUP BY c.tipo
ORDER BY receita DESC;

SELECT v.ano, v.trimestre, t.grupo,
       SUM(v.receita_liquida) AS receita
FROM dw.vw_venda_expedida v
JOIN dw.dim_territorio t ON t.territorio_sk = v.territorio_sk
GROUP BY v.ano, v.trimestre, t.grupo
ORDER BY v.ano, v.trimestre, t.grupo;

SELECT v.dia_semana_iso,
       COUNT(DISTINCT v.pedido_id) AS pedidos,
       SUM(v.receita_liquida) AS receita
FROM dw.vw_venda_expedida v
GROUP BY v.dia_semana_iso
ORDER BY v.dia_semana_iso;
