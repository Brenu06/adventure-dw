"""Fluxo AdventureWorks: preparação, stage, dimensões, fato e indicadores."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from uuid import uuid4

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import TaskGroup, dag, get_current_context, task


DW = "adventureworks_dw"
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
    for conn_id, tipo in (("adventureworks_source", "mssql"), (DW, "postgres")):
        connection = Connection.get(conn_id)
        if connection.conn_type != tipo:
            raise RuntimeError(f"Connection {conn_id} deve ser do tipo {tipo}.")
        if not all((connection.host, connection.port, connection.schema,
                    connection.login, connection.password)):
            raise RuntimeError(f"Connection incompleta: {conn_id}.")
        connections[conn_id] = connection
    return connections["adventureworks_source"], connections[DW]


def sql(task_id, arquivo):
    return SQLExecuteQueryOperator(
        task_id=task_id,
        conn_id=DW,
        sql=arquivo,
        autocommit=False,
    )


@dag(
    dag_id="adventureworks_indicadores",
    schedule="@daily",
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
        estrutura = sql("verificar_dw", "preparacao/estrutura.sql")

        @task(task_id="inicializar_estrutura")
        def inicializar_estrutura():
            from etl import init

            _, target = conexoes_do_airflow()
            return init(target)

        inicializar = inicializar_estrutura()

    with TaskGroup("extracao", tooltip="Origem -> stage"):
        @task(task_id="extrair_para_stage", pool="origem_sqlserver")
        def extrair_para_stage():
            from etl import extrair

            source, target = conexoes_do_airflow()
            return extrair(source, target)

        carga_stage = extrair_para_stage()

    with TaskGroup("dimensoes", tooltip="Stage -> dimensoes"):
        dimensoes = {
            nome: sql(f"carregar_dim_{nome}", f"carga/dim_{nome}.sql")
            for nome in ("produto", "cliente", "territorio", "vendedor", "data")
        }

    with TaskGroup("fato", tooltip="Stage -> fato"):
        fato = sql("carregar_fato_venda", "carga/fato_venda.sql")

    with TaskGroup("qualidade", tooltip="Validacoes da carga"):
        qualidade = [
            sql(f"validar_{nome}", f"qualidade/{nome}.sql")
            for nome in ("cabecalhos", "datas", "checkpoints")
        ]

    with TaskGroup("indicadores", tooltip="Dez indicadores em views SQL"):
        @task
        def calcular_indicador(nome):
            from etl import kpi

            _, target = conexoes_do_airflow()
            return {"nome": nome, "resultado": kpi(nome, target)}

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
    carga_stage >> list(dimensoes.values())
    list(dimensoes.values()) >> fato
    fato >> qualidade
    fato >> indicadores
    qualidade >> gerar_evidencias(indicadores)


vendas()
