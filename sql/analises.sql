-- Consultas de análise que aprofundam os indicadores (não fazem parte da DAG).
-- Usam a mesma base dos KPIs: dw.vw_venda_expedida (só pedidos expedidos).

-- A1. Margem estimada por categoria e subcategoria, da mais para a menos rentável.
SELECT p.categoria, p.subcategoria,
       SUM(v.receita_liquida) AS receita,
       SUM(v.receita_liquida - v.custo_estimado) AS margem,
       ROUND(100 * SUM(v.receita_liquida - v.custo_estimado) / NULLIF(SUM(v.receita_liquida), 0), 1) AS margem_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_produto p ON p.produto_sk = v.produto_sk
GROUP BY p.categoria, p.subcategoria
ORDER BY margem DESC;

-- A2. Perfil de cliente: lojas (revenda) x pessoas físicas.
SELECT c.tipo,
       COUNT(DISTINCT v.cliente_sk) AS clientes,
       SUM(v.receita_liquida) AS receita,
       SUM(v.receita_liquida) / NULLIF(COUNT(DISTINCT v.cliente_sk), 0) AS receita_por_cliente,
       ROUND(100 * SUM(v.receita_liquida - v.custo_estimado) / NULLIF(SUM(v.receita_liquida), 0), 1) AS margem_pct
FROM dw.vw_venda_expedida v
JOIN dw.dim_cliente c ON c.cliente_sk = v.cliente_sk
GROUP BY c.tipo
ORDER BY receita DESC;

-- A3. Sazonalidade: receita por trimestre em cada grupo geográfico.
SELECT v.ano, v.trimestre, t.grupo,
       SUM(v.receita_liquida) AS receita
FROM dw.vw_venda_expedida v
JOIN dw.dim_territorio t ON t.territorio_sk = v.territorio_sk
GROUP BY v.ano, v.trimestre, t.grupo
ORDER BY v.ano, v.trimestre, t.grupo;

-- A4. Dia da semana do pedido (1 = segunda ... 7 = domingo).
SELECT v.dia_semana_iso,
       COUNT(DISTINCT v.pedido_id) AS pedidos,
       SUM(v.receita_liquida) AS receita
FROM dw.vw_venda_expedida v
GROUP BY v.dia_semana_iso
ORDER BY v.dia_semana_iso;
