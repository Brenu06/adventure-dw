from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import TaskGroup, dag, get_current_context, task

ETL = "adventureworks_etl"
DW = "adventureworks_dw"
GRUPOS = ("produto", "cliente", "territorio", "vendedor", "vendas")
DIMENSOES = ("produto", "cliente", "territorio", "vendedor")
INDICADORES = (
    "kpi_01_margem_bruta",
    "kpi_02_variacao_anual",
    "kpi_03_receita_por_territorio",
    "kpi_04_ranking_vendedores",
    "kpi_05_top_produtos",
    "kpi_06_concentracao_clientes",
    "kpi_07_recompra",
    "kpi_08_tamanho_pedido",
    "kpi_09_prazo_envio",
    "kpi_10_cobertura_portfolio",
)


def execucao_id():
    context = get_current_context()
    return str(uuid5(NAMESPACE_URL, context["dag"].dag_id + "/" + context["run_id"]))


def sql(task_id, arquivo, database=DW):
    return SQLExecuteQueryOperator(
        task_id=task_id, conn_id=ETL, database=database, sql=arquivo, autocommit=False
    )


@dag(
    dag_id="adventureworks_simples",
    schedule="0 0 * * *",
    start_date=datetime(2026, 10, 21, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(minutes=45),
    template_searchpath=["/app/sql"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["adventureworks", "incremental", "stage"],
    doc_md=__doc__,
)
def vendas():
    with TaskGroup("preparacao", tooltip="Confere ETL, DW, Change Tracking e checkpoints"):
        estruturas = [
            sql("verificar_etl", "preparacao/estrutura_etl.sql", ETL),
            sql("verificar_dw", "preparacao/estrutura_dw.sql"),
        ]

        @task(task_id="verificar_origem")
        def verificar_origem():
            from etl import verificar_origem as verificar

            return verificar()

        origem_ok = verificar_origem()

    @task(pool="origem_sqlserver")
    def extrair(grupo):
        from etl import extrair as extrair_grupo

        return extrair_grupo(grupo, execucao_id())

    with TaskGroup("extracao", tooltip="Origem -> stage, só chaves alteradas"):
        extracoes = {g: extrair.override(task_id=f"extrair_{g}")(g) for g in GRUPOS}

    @task
    def carregar(carga):
        from etl import carregar as carregar_dw

        return carregar_dw(carga)

    with TaskGroup("dimensoes", tooltip="Stage -> dimensões (SCD Tipo 1)"):
        cargas_dim = {
            d: carregar.override(task_id=f"carregar_dim_{d}")(f"dim_{d}") for d in DIMENSOES
        }
        dim_data = carregar.override(task_id="carregar_dim_data")("dim_data")

    with TaskGroup("fato", tooltip="Stage -> fato_venda"):
        fato = carregar.override(task_id="carregar_fato_venda")("fato_venda")

    with TaskGroup("qualidade", tooltip="Regras de consistência do DW e do ETL"):
        validacoes = [
            sql("validar_cabecalhos", "qualidade/cabecalhos.sql"),
            sql("validar_datas", "qualidade/datas.sql"),
            sql("validar_checkpoints", "qualidade/checkpoints.sql", ETL),
        ]

    @task
    def calcular(nome):
        from etl import kpi

        return {"indicador": nome, "linhas": kpi(nome)}

    with TaskGroup("indicadores", tooltip="Dez indicadores em views SQL"):
        indicadores = [calcular.override(task_id=f"calcular_{n[4:]}")(n) for n in INDICADORES]

    @task(task_id="gerar_evidencias")
    def gerar_evidencias(resultados):
        from etl import auditoria

        context = get_current_context()
        identificador = execucao_id()
        evidencia = {
            "execucao_id": identificador,
            "dag_id": context["dag"].dag_id,
            "dag_run_id": context["run_id"],
            "tentativa": context["ti"].try_number,
            "carga": auditoria(identificador),
            "indicadores": {r["indicador"]: r["linhas"] for r in resultados},
        }
        pasta = Path(os.environ["AIRFLOW_HOME"]) / "saidas" / identificador
        pasta.mkdir(parents=True, exist_ok=True)
        arquivo = pasta / f"indicadores-tentativa-{context['ti'].try_number}.json"
        with arquivo.open("w", encoding="utf-8") as saida:
            json.dump(evidencia, saida, ensure_ascii=False, indent=2)
        return {"execucao_id": identificador, "arquivo": str(arquivo)}

    gerar_evidencias(indicadores)

    for extracao in extracoes.values():
        [*estruturas, origem_ok] >> extracao
    for d in DIMENSOES:
        extracoes[d] >> cargas_dim[d]
    extracoes["vendas"] >> dim_data
    [*cargas_dim.values(), dim_data] >> fato
    fato >> validacoes
    for indicador in indicadores:
        validacoes >> indicador


vendas()
