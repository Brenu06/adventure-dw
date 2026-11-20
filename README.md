# AdventureWorks Data Warehouse

Implementação do Data Warehouse da atividade, com PostgreSQL, ETL incremental
em Python e orquestração pelo Apache Airflow.

## Organização

- `sql/dw.sql`: criação das tabelas analíticas.
- `sql/stage.sql`: criação das tabelas intermediárias.
- `sql/carga/`: cargas separadas das dimensões e da fato.
- `sql/qualidade/`: validações da carga.
- `sql/kpis.sql`: views dos dez indicadores.
- `etl/etl.py`: interface curta que coordena a carga.
- `etl/extracao.py`: extração do SQL Server e gravação na stage.
- `etl/conexao.py`: conexões PostgreSQL e SQL Server.
- `etl/indicadores.py`: consulta das views dos indicadores.
- `dags/adventureworks_etl.py`: DAG diária que executa a carga incremental.
- `docs/modelo_estrela.puml`: diagrama do Star Schema.
- `docs/dicionario_dados.md`: dicionário resumido das tabelas analíticas.
- `compose.yaml`: SQL Server, PostgreSQL, executor manual e Airflow.

## Granularidade

Cada registro de `dw.fact_sales` representa uma linha de um pedido
(`SalesOrderDetail`). O identificador natural é a combinação de
`SalesOrderID` e `SalesOrderDetailID`.

## Indicadores atuais

1. Receita líquida mensal;
2. Ticket médio por pedido;
3. Quantidade de pedidos por território;
4. Margem estimada por categoria;
5. Desconto médio por produto;
6. Unidades vendidas por produto;
7. Participação da receita por categoria;
8. Crescimento mensal da receita;
9. Receita por vendedor;
10. Taxa de desconto sobre a receita bruta.

## Carga incremental

O ETL lê somente linhas novas ou modificadas desde o `last_modified_at` salvo
em `dw.etl_watermark`. O filtro considera tanto `SalesOrderDetail.ModifiedDate`
quanto `SalesOrderHeader.ModifiedDate`, permitindo atualizar uma linha da fato
quando os valores do cabeçalho do pedido forem alterados. Dimensões e fato usam
upsert, e a chave natural da fato impede duplicidade.

## Fluxo da DAG

A DAG usa blocos simples para facilitar a explicação:

```text
preparacao.verificar_dw ─┐
preparacao.verificar_origem ─┴→ extracao.carregar_incremental
                                      ↓
                         ┌──────── dimensoes (5 em paralelo)
                         ↓
                              fato.validar_fato
                         ↙                    ↘
          indicadores (10 em paralelo)    qualidade (3 em paralelo)
                         ↘                    ↙
                              gerar_evidencias
```

Embora o bloco `extracao` contenha a tarefa principal de ETL, ela executa as
três etapas técnicas (extração, transformação e carga) em uma transação
controlada. O limite `max_active_tasks=4` controla a concorrência sem
sobrecarregar os bancos. As tarefas seguintes validam o resultado e calculam
os indicadores em paralelo.

## Execução local

1. Copie `.env.example` para `.env` e ajuste as credenciais.
2. Baixe o backup com `python baixar_backup.py`.
3. Restaure o backup no SQL Server e suba os serviços com
   `docker compose --profile airflow up --build`.
4. Acesse o Airflow em `http://localhost:8081` e execute
   `adventureworks_indicadores`.

Para executar sem Airflow, use o perfil de ferramentas após os bancos estarem
saudáveis:

```powershell
docker compose --profile tools run --rm etl
```
