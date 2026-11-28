# Como executar o projeto

Procedimento para executar o Data Warehouse AdventureWorks no Windows com Docker Desktop.

## Requisitos

- Docker Desktop com containers Linux (abra-o e aguarde o motor iniciar);
- PowerShell;
- Python 3.8 ou superior (só para baixar o backup);
- conexão com a internet para baixar as imagens Docker e o backup.

## 1. Configurar o `.env`

Na raiz do projeto:

```powershell
if (-not (Test-Path -LiteralPath '.env')) { Copy-Item -LiteralPath '.env.example' -Destination '.env' }
notepad .env
```

| Variável | Uso |
|---|---|
| `PGETL_PASSWORD` | Senha inicial do SQL Server (`sa`) e do usuário `etl` no PostgreSQL |
| `AIRFLOW_DB_PASSWORD` | Banco de metadados do Airflow |
| `AIRFLOW_USER` e `AIRFLOW_PASSWORD` | Login na interface do Airflow |

`PGETL_PASSWORD` precisa ter ao menos 8 caracteres, com maiúsculas, minúsculas, números e símbolos (exigência do SQL Server). O código do ETL não lê o `.env`: banco, usuário e senha ficam nas Connections do Airflow. Não publique o `.env`.

## 2. Baixar o backup

```powershell
python baixar_backup.py
```

O arquivo é salvo em `backups/AdventureWorks2016.bak`. Um arquivo já existente é preservado.

## 3. Subir os serviços

```powershell
docker compose up -d --build --wait
```

| Serviço | Banco | Conteúdo | Porta local |
|---|---|---|---|
| `sqlserver` | `AdventureWorks2016` | Origem (OLTP) | `14331` |
| `postgres-etl` | `adventureworks_etl` | Stage, checkpoints e auditoria | `54332` |
| `postgres-etl` | `adventureworks_dw` | Modelo estrela e indicadores | `54332` |
| `airflow-db` | `airflow` | Metadados do Airflow | interna |
| `airflow` | — | Interface em [http://localhost:8081](http://localhost:8081) | `8081` |

> **Quem já rodou a versão anterior (watermark):** o PostgreSQL agora usa o volume `dados_etl_dw`, então o novo modelo começa limpo. O volume antigo pode ser removido depois com `docker volume rm adventureworks-simples_destino_etl`.

## 4. Cadastrar as Connections

Entre em [http://localhost:8081](http://localhost:8081) com `AIRFLOW_USER` e `AIRFLOW_PASSWORD`. Abra **Admin → Connections**, clique em **Add Connection** e cadastre:

| Connection ID | Connection Type | Host | Port | Schema | Login | Password |
|---|---|---|---|---|---|---|
| `adventureworks_source` | Microsoft SQL Server | `sqlserver` | `1433` | `AdventureWorks2016` | `sa` | valor de `PGETL_PASSWORD` |
| `adventureworks_etl` | Postgres | `postgres-etl` | `5432` | `adventureworks_etl` | `etl` | valor de `PGETL_PASSWORD` |

O campo **Schema** é o nome do banco. A Connection `adventureworks_etl` dá acesso aos dois bancos do servidor PostgreSQL (`adventureworks_etl` e `adventureworks_dw`). O Airflow guarda a senha criptografada e o código só usa o **Connection ID**.

## 5. Preparar os bancos

Na tela **Dags**, ative `adventureworks_preparacao` e clique em **Trigger**. Ela:

1. restaura o backup no SQL Server, se o banco ainda não existir;
2. habilita o Change Tracking e o isolamento snapshot na origem;
3. cria o banco `adventureworks_dw`, a stage e o controle no banco ETL e o modelo estrela com os indicadores no DW.

Depois disso ela roda todo domingo às 19h de Brasília (`0 22 * * 0`); repetir não altera os dados.

## 6. Executar o ETL

Ative `adventureworks_simples`. Ela roda todo dia às 21h de Brasília (`0 0 * * *`) e também pode ser disparada em **Trigger**. A primeira execução faz a carga completa (121.317 itens na fato); as seguintes processam só o que mudou na origem.

As 28 tarefas ficam em sete blocos: `preparacao`, `extracao` (pool `origem_sqlserver`, 2 vagas), `dimensoes`, `fato`, `qualidade`, `indicadores` e `gerar_evidencias`. Na aba **Grafo**, use **Expandir todos os grupos** para ver as tarefas.

## 7. Conferir os dados

Checkpoints e auditoria (banco ETL):

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_etl -c "SELECT grupo, versao, atualizado_em FROM etl.controle ORDER BY grupo;"
```

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_etl -c "SELECT grupo, modo, linhas_stage, linhas_gravadas, carregado_em FROM etl.carga ORDER BY carregado_em DESC, grupo LIMIT 10;"
```

Fato e um indicador (banco DW):

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_dw -c "SELECT COUNT(*) FROM dw.fato_venda;"
```

```powershell
docker compose exec postgres-etl psql -U etl -d adventureworks_dw -c "SELECT * FROM dw.kpi_01_margem_bruta;"
```

## 8. Parar e retomar

```powershell
docker compose stop
```

```powershell
docker compose up -d --wait
```

Os dados e as Connections ficam nos volumes. Não use `docker compose down -v`: ele apaga os volumes, os bancos e as Connections.
