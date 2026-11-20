"""Fluxo AdventureWorks: preparação, stage, dimensões, fato e indicadores."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from uuid import uuid4

from airflow.sdk import TaskGroup, dag, get_current_context, task


ETL = "adventureworks_etl"
INDICADORES = (
    "kpi_receita_liquida_mensal",
    "kpi_ticket_medio",
    "kpi_pedidos_por_territorio",
    "kpi_margem_por_categoria",
    "kpi_desconto_medio_por_produto",
    "kpi_unidades_por_produto",
    "kpi_participacao_por_categoria",
    "kpi_crescimento_mensal",
    "kpi_receita_por_vendedor",
    "kpi_taxa_de_desconto",
)


def conexoes_do_airflow():
    """Resolve as Connections do Airflow pelos seus conn_id."""
    from airflow.sdk import Connection

    connections = {}
    for conn_id, tipo in (("adventureworks_source", "mssql"), (ETL, "postgres")):
        connection = Connection.get(conn_id)
        if connection.conn_type != tipo:
            raise RuntimeError(f"Connection {conn_id} deve ser do tipo {tipo}.")
        if not all((connection.host, connection.port, connection.schema,
                    connection.login, connection.password)):
            raise RuntimeError(f"Connection incompleta: {conn_id}.")
        connections[conn_id] = connection
    return connections["adventureworks_source"], connections[ETL]


@dag(
    dag_id="adventureworks_simples",
    schedule="0 0 * * *",
    start_date=datetime(2026, 10, 21, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    template_searchpath=["/app/sql"],
    dagrun_timeout=timedelta(minutes=45),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["adventureworks", "incremental", "stage"],
)
def vendas():
    with TaskGroup("preparacao", tooltip="Cria e confere os schemas"):
        @task(task_id="inicializar_estrutura")
        def inicializar_estrutura():
            from etl import init

            _, etl = conexoes_do_airflow()
            return init(etl, etl)

        inicializar = inicializar_estrutura()

        @task(task_id="verificar_dw")
        def verificar_dw():
            from etl import executar_sql

            _, etl = conexoes_do_airflow()
            executar_sql("preparacao/estrutura.sql", etl, "adventureworks_dw")
            return {"dw": "verificado"}

        estrutura = verificar_dw()

    with TaskGroup("extracao", tooltip="Origem -> stage"):
        @task(task_id="extrair_para_stage", pool="origem_sqlserver")
        def extrair_para_stage():
            from etl import extrair

            source, etl = conexoes_do_airflow()
            return extrair(source, etl, etl)

        carga_stage = extrair_para_stage()

    with TaskGroup("dimensoes", tooltip="Stage -> dimensoes"):
        @task
        def carregar_dimensao(nome):
            from etl import executar_sql

            _, etl = conexoes_do_airflow()
            executar_sql(f"carga/dim_{nome}.sql", etl, "adventureworks_dw")
            return {"dimensao": nome}

        dimensoes = [
            carregar_dimensao.override(task_id=f"carregar_dim_{nome}")(nome)
            for nome in ("produto", "cliente", "territorio", "vendedor", "data")
        ]

    with TaskGroup("fato", tooltip="Stage -> fato"):
        @task(task_id="carregar_fato_venda")
        def carregar_fato():
            from etl import executar_sql

            _, etl = conexoes_do_airflow()
            executar_sql("carga/fato_venda.sql", etl, "adventureworks_dw")
            return {"fato": "carregada"}

        fato = carregar_fato()

    with TaskGroup("qualidade", tooltip="Validacoes da carga"):
        @task
        def validar(nome):
            from etl import executar_sql

            _, etl = conexoes_do_airflow()
            executar_sql(f"qualidade/{nome}.sql", etl, "adventureworks_dw")
            return {"validacao": nome}

        qualidade = [
            validar.override(task_id=f"validar_{nome}")(nome)
            for nome in ("cabecalhos", "datas", "checkpoints")
        ]

    with TaskGroup("indicadores", tooltip="Dez indicadores em views SQL"):
        @task
        def calcular_indicador(nome):
            from etl import kpi

            _, etl = conexoes_do_airflow()
            return {"nome": nome, "resultado": kpi(nome, etl, "adventureworks_dw")}

        indicadores = [
            calcular_indicador.override(task_id=f"calcular_{nome}")(nome)
            for nome in INDICADORES
        ]

    @task(task_id="gerar_evidencias")
    def gerar_evidencias(indicadores):
        context = get_current_context()
        identificador = f"{context['dag'].dag_id}-{context['run_id']}-{uuid4()}"
        pasta = Path(os.environ["AIRFLOW_HOME"]) / "saidas" / identificador
        pasta.mkdir(parents=True, exist_ok=True)
        arquivo = pasta / "indicadores.json"
        with arquivo.open("x", encoding="utf-8") as output:
            json.dump(
                {"dag_id": context["dag"].dag_id,
                 "run_id": context["run_id"],
                 "indicadores": indicadores},
                output,
                ensure_ascii=False,
                indent=2,
            )
        return str(arquivo)

    [estrutura, inicializar] >> carga_stage
    carga_stage >> dimensoes
    dimensoes >> fato
    fato >> qualidade
    fato >> indicadores
    qualidade >> gerar_evidencias(indicadores)


vendas()
