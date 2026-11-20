# Data Warehouse AdventureWorks com Apache Airflow

Data Warehouse em **PostgreSQL** no modelo **estrela (Star Schema)**, populado a partir do banco OLTP **AdventureWorks2016** hospedado no SQL Server. O ETL é incremental, usa uma área de stage separada e é orquestrado pelo **Apache Airflow 3** em tarefas paralelas.

O projeto calcula dez indicadores de vendas diretamente por views SQL sobre a tabela fato e suas dimensões.

## Arquitetura

```text
SQL Server
AdventureWorks2016
        |
        | ETL incremental por ModifiedDate
        v
PostgreSQL - adventureworks_etl
stage + watermark
        |
        | Carga SQL
        v
PostgreSQL - adventureworks_dw
modelo estrela + indicadores
```

Os dados de controle do ETL e a área de stage ficam no banco `adventureworks_etl`. O modelo dimensional, a fato e as views dos indicadores ficam no banco `adventureworks_dw`. Os dois bancos estão no mesmo servidor PostgreSQL `postgres-etl`.

## Estrutura do repositório

| Caminho | Conteúdo |
|---|---|
| `dags/adventureworks_preparacao.py` | DAG semanal responsável pela preparação dos bancos |
| `dags/adventureworks_etl.py` | DAG diária `adventureworks_simples` com o fluxo incremental |
| `etl/conexao.py` | Abstração das conexões com SQL Server e PostgreSQL |
| `etl/extracao.py` | Extração incremental e gravação dos dados na stage |
| `etl/preparacao.py` | Restauração da origem e criação do banco de DW |
| `etl/etl.py` | Inicialização dos schemas, execução das cargas e coordenação curta |
| `etl/indicadores.py` | Consulta das views dos indicadores |
| `sql/dw.sql` | Modelo estrela no banco DW |
| `sql/stage.sql` | Schemas e tabelas da área de stage |
| `sql/carga/*.sql` | Cargas separadas das dimensões e da fato |
| `sql/qualidade/*.sql` | Validações executadas após a carga |
| `sql/kpis.sql` | Dez views SQL dos indicadores |
| `docs/modelo_estrela.puml` | Diagrama PlantUML do modelo estrela |
| `docs/dicionario_dados.md` | Dicionário resumido do modelo |
| `EXECUCAO.md` | Passo a passo para subir e executar o projeto |
| `TESTE.md` | Roteiro operacional para testar a implementação |

## Modelo estrela

Granularidade da fato: **uma linha de `Sales.SalesOrderDetail`**, ou seja, um item de um pedido de venda.

A chave natural da fato é a combinação:

```text
(sales_order_id, sales_order_detail_id)
```

Dimensões implementadas:

- `dw.dim_date`;
- `dw.dim_product`;
- `dw.dim_customer`;
- `dw.dim_salesperson`;
- `dw.dim_territory`.

O diagrama está disponível em [docs/modelo_estrela.puml](docs/modelo_estrela.puml). A explicação das tabelas e campos está em [docs/dicionario_dados.md](docs/dicionario_dados.md).

## Carga incremental

A carga incremental usa `ModifiedDate` como marca temporal:

1. `stage.etl_watermark` guarda o último valor já processado da fonte.
2. A extração consulta somente linhas cuja `SalesOrderDetail.ModifiedDate` ou `SalesOrderHeader.ModifiedDate` seja posterior ao watermark.
3. Os dados extraídos são organizados e gravados na stage.
4. Dimensões e fato são carregadas por upsert, evitando duplicidade.
5. Após a carga da fato, o watermark é atualizado com a maior data modificada processada.
6. Na execução seguinte sem alterações, a extração retorna zero linhas e a stage fica vazia.

O processo não usa Change Tracking do SQL Server. A rastreabilidade incremental é feita pelo watermark e pelos campos `ModifiedDate` da origem.

## DAG de preparação

A DAG `adventureworks_preparacao` possui três tarefas:

- `restaurar_origem`: verifica ou restaura o AdventureWorks2016 no SQL Server;
- `criar_banco_dw`: cria o banco `adventureworks_dw`;
- `criar_estruturas`: cria os schemas de stage e DW.

A DAG possui agendamento semanal para domingo às 19h no horário de Brasília.

## DAG do ETL

A DAG `adventureworks_simples` possui blocos simples para facilitar sua explicação:

```text
preparacao
    |
extracao_para_stage
    |
5 dimensoes em paralelo
    |
carga_da_fato
    |
3 validacoes em paralelo + 10 indicadores em paralelo
    |
gerar_evidencias
```

O limite `max_active_tasks=4` controla o número máximo de tarefas executadas em paralelo.

## Senhas e Connections

O código não contém senhas fixas nas DAGs. Os dados de conexão são obtidos pelo Airflow pelas Connections:

- `adventureworks_source`, tipo Microsoft SQL Server;
- `adventureworks_etl`, tipo Postgres.

O `.env`, que não deve ser publicado, fornece as configurações usadas pelo Docker Compose e pela inicialização do Airflow.

## Indicadores

| Nº | Indicador | View |
|---|---|---|
| 1 | Receita líquida mensal | `dw.kpi_receita_liquida_mensal` |
| 2 | Ticket médio por pedido | `dw.kpi_ticket_medio` |
| 3 | Quantidade de pedidos por território | `dw.kpi_pedidos_por_territorio` |
| 4 | Margem estimada por categoria | `dw.kpi_margem_por_categoria` |
| 5 | Desconto médio por produto | `dw.kpi_desconto_medio_por_produto` |
| 6 | Unidades vendidas por produto | `dw.kpi_unidades_por_produto` |
| 7 | Participação da receita por categoria | `dw.kpi_participacao_por_categoria` |
| 8 | Crescimento mensal da receita | `dw.kpi_crescimento_mensal` |
| 9 | Receita por vendedor | `dw.kpi_receita_por_vendedor` |
| 10 | Taxa de desconto sobre a receita bruta | `dw.kpi_taxa_de_desconto` |

## Como executar

Consulte [EXECUCAO.md](EXECUCAO.md) para o procedimento completo.

Resumo:

```powershell
python baixar_backup.py
docker compose --profile airflow up -d --build --wait
```

Depois, cadastre as duas Connections no Airflow, execute uma vez a DAG `adventureworks_preparacao` e dispare ou agende a DAG `adventureworks_simples`.

## Testes

Para o roteiro completo de validação da instalação, das DAGs, dos bancos, da carga completa e da carga incremental, consulte [TESTE.md](TESTE.md).
