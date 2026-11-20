# Como executar o projeto

Este documento descreve o procedimento completo para executar o Data Warehouse AdventureWorks no Windows com Docker Desktop.

## Requisitos

- Docker Desktop com suporte a containers Linux;
- PowerShell;
- Python 3.8 ou superior;
- conexão com a internet para baixar a imagem Docker e o backup do AdventureWorks.

## 1. Configurar o arquivo `.env`

Na raiz do projeto, copie o modelo:

```powershell
Copy-Item -LiteralPath .env.example -Destination .env
notepad .env
```

O arquivo possui estas variáveis:

| Variável | Uso |
|---|---|
| `PGETL_PASSWORD` | Senha do SQL Server e do usuário `etl` no PostgreSQL |
| `AIRFLOW_DB_PASSWORD` | Senha do banco de metadados do Airflow |
| `AIRFLOW_USER` | Usuário da interface do Airflow |
| `AIRFLOW_PASSWORD` | Senha da interface do Airflow |

Não publique o `.env`. A senha pode ser alterada antes da primeira criação dos volumes Docker.

## 2. Baixar o backup

Execute:

```powershell
python baixar_backup.py
```

O arquivo será salvo em:

```text
backups/AdventureWorks2016.bak
```

## 3. Subir os serviços

Na raiz do projeto, execute:

```powershell
docker compose --profile airflow up -d --build --wait
```

O Docker cria os seguintes serviços:

| Serviço | Finalidade | Porta local |
|---|---|---|
| `sqlserver` | AdventureWorks2016 e origem OLTP | `14331` |
| `postgres-etl` | Stage, watermark e banco DW | `54332` |
| `airflow-db` | Metadados do Airflow | Interna |
| `airflow` | Interface e execução das DAGs | `8081` |

A interface ficará disponível em:

```text
http://localhost:8081
```

## 4. Confirmar os containers

```powershell
docker compose --profile airflow ps
```

Todos os serviços dependentes devem estar com estado `running` ou `healthy`.

## 5. Cadastrar as Connections

Acesse o Airflow e abra:

```text
Admin -> Connections
```

Cadastre:

| Conn ID | Tipo | Host | Porta | Schema | Login | Senha |
|---|---|---|---|---|---|---|
| `adventureworks_source` | Microsoft SQL Server | `sqlserver` | `1433` | `AdventureWorks2016` | `sa` | valor de `PGETL_PASSWORD` |
| `adventureworks_etl` | Postgres | `postgres-etl` | `5432` | `adventureworks_etl` | `etl` | valor de `PGETL_PASSWORD` |

As Connections são utilizadas pelas DAGs; as DAGs não contêm as credenciais diretamente.

## 6. Executar a preparação

Na tela `Dags`, encontre:

```text
adventureworks_preparacao
```

Ative a DAG e clique em `Trigger DAG`.

A preparação executa:

1. restauração ou verificação do SQL Server;
2. criação do banco `adventureworks_dw`;
3. criação dos schemas e tabelas da stage e do DW.

Não execute novamente a preparação enquanto suas tarefas estiverem em execução.

## 7. Executar o ETL

Ative:

```text
adventureworks_simples
```

Na primeira execução:

- os dados são extraídos da origem;
- a stage é preenchida;
- as dimensões são carregadas;
- a fato recebe 121.317 registros;
- os indicadores são calculados.

Em execuções posteriores sem alterações na origem, nenhuma linha nova é processada.

A DAG pode ser executada manualmente pelo botão `Trigger DAG` ou automaticamente pelo agendamento diário.

## 8. Conferir os dados

Banco de stage:

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_etl -c "SELECT source_name, last_modified_at FROM stage.etl_watermark;"
```

Banco DW:

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_dw -c "SELECT COUNT(*) FROM dw.fact_sales;"
```

## 9. Parar e retomar

Parar os containers mantendo os dados:

```powershell
docker compose stop
```

Retomar:

```powershell
docker compose start
```

Não utilize:

```powershell
docker compose down -v
```

Esse comando remove os volumes e apaga os bancos, metadados e dados carregados.
