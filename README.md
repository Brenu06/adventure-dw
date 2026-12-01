# Data Warehouse AdventureWorks com Apache Airflow

Data Warehouse em **PostgreSQL** no modelo **estrela (Star Schema)**, populado a partir do banco OLTP **AdventureWorks2016 (SQL Server)** por um ETL **incremental com área de stage**, baseado em **Change Tracking**. O fluxo é orquestrado pelo **Apache Airflow 3** em blocos de tarefas paralelas e calcula dez indicadores de vendas em views SQL.

## Arquitetura

```text
SQL Server (AdventureWorks2016 + Change Tracking + snapshot)
   |  EXTRAÇÃO (Python): só chaves alteradas, 5 grupos, pool de 2 conexões
   v
PostgreSQL - adventureworks_etl
   stage (lote + 6 tabelas) · etl.controle (checkpoints) · etl.carga (auditoria)
   |  CARGA (SQL): SCD Tipo 1, chaves substitutas, membros inferidos
   v
PostgreSQL - adventureworks_dw
   1 fato + 6 dimensões  -->  vw_venda_expedida  -->  10 views de indicadores
```

A origem só é lida no bloco de extração, com consultas curtas por chave primária em isolamento *snapshot*, que não bloqueia quem grava. O trabalho pesado roda depois, no PostgreSQL. Os dados de controle do ETL e o modelo dimensional ficam em bancos separados do mesmo servidor (`postgres-etl`).

## Estrutura do repositório

| Caminho | Conteúdo |
|---|---|
| `dags/adventureworks_preparacao.py` | DAG semanal: restaura a origem, habilita o Change Tracking e cria as estruturas |
| `dags/adventureworks_etl.py` | DAG diária `adventureworks_simples` (28 tarefas em 7 blocos) |
| `etl/conexao.py` | Conexões a partir das Connections do Airflow (SQL Server, snapshot e PostgreSQL) |
| `etl/extracao.py` | Grupos de extração, consultas de Change Tracking e gravação na stage |
| `etl/etl.py` | Pré-condições da origem e carga stage → DW |
| `etl/indicadores.py` | Leitura das views dos indicadores e da auditoria |
| `etl/preparacao.py` | Restauração da origem, Change Tracking e criação das estruturas |
| `sql/origem.sql` | SQL Server: habilita Change Tracking e snapshot |
| `sql/stage.sql` · `sql/etl.sql` | Banco ETL: stage, checkpoints e auditoria |
| `sql/dw.sql` | Banco DW: modelo estrela |
| `sql/carga/*.sql` | Carga stage → DW: uma dimensão por arquivo e a fato |
| `sql/qualidade/*.sql` | Validações executadas após a carga |
| `sql/preparacao/*.sql` | Verificações de estrutura no início da DAG |
| `sql/kpis.sql` | View base e dez indicadores |
| `sql/analises.sql` | Consultas de análise: margem por subcategoria, perfil de cliente, sazonalidade e dia da semana |
| `docs/modelo_estrela.puml` | Diagrama do modelo estrela (PlantUML) |
| `docs/dicionario_dados.md` | Dicionário de dados (DW, stage e controle) |
| `EXECUCAO.md` | Passo a passo de execução |
| `TESTE.md` | Roteiro de testes (local, fora do Git) |

## Modelo estrela

Grão da fato `dw.fato_venda`: **um item de pedido de venda** (`Sales.SalesOrderDetail`), com chave primária `(pedido_id, item_id)`.

Dimensões:

- `dim_data`: papel múltiplo (pedido, vencimento e envio);
- `dim_produto`: subcategoria e categoria desnormalizadas, **custo padrão** e **preço de lista**;
- `dim_cliente`: loja ou pessoa;
- `dim_territorio`: território, país e grupo geográfico;
- `dim_vendedor`: membro 0 para vendas sem vendedor (online);
- `dim_canal`: revendedor ou online.

![Modelo estrela](docs/img/modelo_estrela.png)

Fonte do diagrama em [docs/modelo_estrela.puml](docs/modelo_estrela.puml) (para regerar a imagem: `docker run --rm -v "${PWD}/docs:/data" plantuml/plantuml -tpng -o /data/img /data/modelo_estrela.puml`) e detalhes em [docs/dicionario_dados.md](docs/dicionario_dados.md).

## Carga incremental com stage

1. `sql/origem.sql` habilita o **Change Tracking** nas dez tabelas de origem usadas.
2. As tabelas são divididas em **cinco grupos** (produto, cliente, território, vendedor e vendas), cada um com o seu **checkpoint** em `etl.controle`.
3. **Extração**: cada grupo lê `CHANGETABLE(CHANGES ..., checkpoint)` e grava na stage só as linhas alteradas, com a operação (`I`, `U` ou `D`). Mudanças indiretas também entram: alterar uma pessoa atualiza o cliente e o vendedor dela. Sem checkpoint, o grupo faz carga completa.
4. **Carga**: um arquivo SQL por destino aplica a stage ao DW (upsert SCD Tipo 1, exclusões, chaves substitutas) em uma transação. Só depois do commit no DW o checkpoint do grupo avança. Se algo falhar, a execução seguinte relê as mesmas mudanças sem duplicar dados.
5. **Membros inferidos**: se uma venda chega antes da sua dimensão, a carga da fato cria a linha da dimensão marcada como `inferido`, e a próxima carga da dimensão a completa.
6. A origem tem uma identidade (`DWSourceEpoch`): se o banco for restaurado de novo, o ETL recusa aplicar checkpoints antigos.

## DAGs

`adventureworks_preparacao` (domingo, 19h de Brasília): `origem.restaurar_origem` → `origem.habilitar_change_tracking`, em paralelo com `destino.criar_estruturas`.

`adventureworks_simples` (diária, 21h de Brasília), em sete blocos:

```text
preparacao (3) -> extracao (5, pool origem_sqlserver) -> dimensoes (5) -> fato (1)
   -> qualidade (3) -> indicadores (10) -> gerar_evidencias
```

Cada dimensão começa assim que a sua extração termina; a fato espera todas as dimensões. Os dez indicadores rodam em tarefas separadas e o resultado, com a auditoria da carga, vai para um JSON em `$AIRFLOW_HOME/saidas/<execucao_id>/`. O limite `max_active_tasks=4` controla o paralelismo.

## Senhas e Connections

O código não contém senhas: usa apenas os IDs das Connections `adventureworks_source` (Microsoft SQL Server) e `adventureworks_etl` (Postgres), cadastradas manualmente em **Admin → Connections**. O `.env`, fora do Git, serve só para o Docker Compose criar os bancos e o login do Airflow.

## Indicadores

Scripts dos indicadores em [INDICADORES.md](INDICADORES.md); consultas prontas para o DBeaver em [sql/consultas_indicadores.sql](sql/consultas_indicadores.sql).

Todos partem de `dw.vw_venda_expedida` (itens de pedidos expedidos, `status = 5`). "Receita" é a receita líquida, após descontos, sem impostos e frete.

| Nº | Indicador | View | O que mede |
|---|---|---|---|
| 1 | Margem bruta estimada | `dw.kpi_01_margem_bruta` | Receita − custo padrão × quantidade, em valor e % |
| 2 | Variação anual (YoY) e acumulado no ano | `dw.kpi_02_variacao_anual` | Cada mês contra o mesmo mês do ano anterior, com YTD |
| 3 | Receita por território | `dw.kpi_03_receita_por_territorio` | Receita, pedidos e participação de cada território |
| 4 | Ranking de vendedores | `dw.kpi_04_ranking_vendedores` | Posição, receita, pedidos, clientes atendidos e participação |
| 5 | Top 10 produtos | `dw.kpi_05_top_produtos` | Produtos de maior receita, com margem e participação |
| 6 | Concentração de receita (Pareto) | `dw.kpi_06_concentracao_clientes` | Fatia da receita gerada pelos 20% maiores clientes |
| 7 | Taxa de recompra | `dw.kpi_07_recompra` | % de clientes com 2 ou mais pedidos e pedidos por cliente |
| 8 | Tamanho do pedido por canal | `dw.kpi_08_tamanho_pedido` | Itens e unidades por pedido (online, revendedor e total) |
| 9 | Prazo de envio por canal | `dw.kpi_09_prazo_envio` | Dias entre pedido e envio: média, mínimo e máximo |
| 10 | Cobertura do portfólio | `dw.kpi_10_cobertura_portfolio` | % dos produtos do catálogo com ao menos uma venda, por categoria |

A margem usa o custo padrão **atual** do produto (dimensão SCD Tipo 1), por isso é uma estimativa e não o custo histórico de cada venda.

O KPI 2 considera só **meses completos**: o mês inteiro precisa estar entre a primeira e a última data de pedido, e nenhum canal pode ter parado de vender antes dele. No AdventureWorks isso exclui maio de 2011 (dados começam em 31/05) e junho de 2014 (o canal revendedor para em 01/05/2014), que distorceriam a comparação anual.

## Como executar

Veja [EXECUCAO.md](EXECUCAO.md). Resumo:

```powershell
python baixar_backup.py
docker compose up -d --build --wait   # http://localhost:8081
```

Depois, cadastre as duas Connections no Airflow, dispare a DAG `adventureworks_preparacao` uma vez e ative a DAG `adventureworks_simples`.
