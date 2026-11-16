"""DAG incremental com ramificações paralelas e tarefas curtas."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from uuid import uuid4

from airflow.sdk import TaskGroup, dag, get_current_context, task


DIMENSOES = ("date", "product", "customer", "salesperson", "territory")
INDICADORES = (
    "receita_liquida_mensal",
    "ticket_medio",
    "pedidos_por_territorio",
    "margem_por_categoria",
    "desconto_medio_por_produto",
    "unidades_por_produto",
    "participacao_por_categoria",
    "crescimento_mensal",
    "receita_por_vendedor",
    "taxa_de_desconto",
)


@dag(
    dag_id="adventureworks_indicadores",
    schedule="@daily",
    start_date=datetime(2026, 10, 21, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    dagrun_timeout=timedelta(minutes=45),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["adventureworks", "incremental", "indicadores"],
)
def vendas():
    with TaskGroup("preparacao", tooltip="Pré-condições independentes"):
        @task(task_id="verificar_dw")
        def verificar_dw():
            from etl import execute_schema, target_connection

            with target_connection() as target:
                execute_schema(target)
                target.commit()
            return "dw_schema_ok"

        @task(task_id="verificar_origem")
        def verificar_origem():
            from etl import source_connection

            with source_connection() as source:
                source.cursor().execute("SELECT 1")
            return "origem_ok"

        estrutura = verificar_dw()
        origem = verificar_origem()

    with TaskGroup("extracao", tooltip="Carga incremental da origem"):
        @task(task_id="carregar_incremental", pool="origem_sqlserver")
        def carregar_incremental():
            from etl import run

            return run()

        carga = carregar_incremental()

    with TaskGroup("dimensoes", tooltip="Validações paralelas das dimensões"):
        @task
        def validar_dimensao(nome):
            from etl import target_connection

            tabelas = {
                "date": "dw.dim_date",
                "product": "dw.dim_product",
                "customer": "dw.dim_customer",
                "salesperson": "dw.dim_salesperson",
                "territory": "dw.dim_territory",
            }
            with target_connection() as target:
                total = target.execute(
                    f"SELECT COUNT(*) AS total FROM {tabelas[nome]}"
                ).fetchone()["total"]
            if total == 0:
                raise RuntimeError(f"A dimensão {nome} está vazia.")
            return {"dimensao": nome, "linhas": total}

        dimensoes = [
            validar_dimensao.override(task_id=f"validar_{nome}")(nome)
            for nome in DIMENSOES
        ]

    with TaskGroup("fato", tooltip="Validação da tabela fato"):
        @task(task_id="validar_fato")
        def validar_fato():
            from etl import target_connection

            with target_connection() as target:
                total = target.execute(
                    "SELECT COUNT(*) AS total FROM dw.fact_sales"
                ).fetchone()["total"]
            if total == 0:
                raise RuntimeError("A tabela fato está vazia.")
            return total

        fato = validar_fato()

    with TaskGroup("indicadores", tooltip="Dez indicadores calculados em paralelo"):
        @task
        def calcular_indicador(nome):
            from etl import kpi

            return {"nome": nome, "resultado": kpi(nome)}

        indicadores = {
            nome: calcular_indicador.override(task_id=f"calcular_{nome}")(nome)
            for nome in INDICADORES
        }

    with TaskGroup("qualidade", tooltip="Validações independentes da carga"):
        @task
        def validar_qualidade(regra):
            from etl import target_connection

            consultas = {
                "watermark": """
                    SELECT COUNT(*) AS total
                    FROM dw.etl_watermark
                    WHERE source_name = 'sales'
                """,
                "duplicidade": """
                    SELECT COUNT(*) AS total
                    FROM (
                        SELECT sales_order_id, sales_order_detail_id, COUNT(*) AS quantidade
                        FROM dw.fact_sales
                        GROUP BY sales_order_id, sales_order_detail_id
                        HAVING COUNT(*) > 1
                    ) duplicados
                """,
                "chaves_nulas": """
                    SELECT COUNT(*) AS total
                    FROM dw.fact_sales
                    WHERE product_key IS NULL OR customer_key IS NULL
                """,
            }
            with target_connection() as target:
                resultado = target.execute(consultas[regra]).fetchone()["total"]
            if regra == "watermark" and resultado != 1:
                raise RuntimeError("Watermark da carga não encontrado.")
            if regra != "watermark" and resultado != 0:
                raise RuntimeError(f"Falha de qualidade: {regra}.")
            return {"regra": regra, "resultado": resultado}

        qualidades = [
            validar_qualidade.override(task_id=f"validar_{regra}")(regra)
            for regra in ("watermark", "duplicidade", "chaves_nulas")
        ]

    @task(task_id="gerar_evidencias")
    def gerar_evidencias(resultados, qualidades):
        context = get_current_context()
        identificador = f"{context['dag'].dag_id}-{context['run_id']}-{uuid4()}"
        pasta = Path(os.environ["AIRFLOW_HOME"]) / "saidas" / identificador
        pasta.mkdir(parents=True, exist_ok=True)
        arquivo = pasta / "indicadores.json"
        with arquivo.open("x", encoding="utf-8") as output:
            json.dump(
                {
                    "dag_id": context["dag"].dag_id,
                    "run_id": context["run_id"],
                    "indicadores": resultados,
                    "qualidade": qualidades,
                },
                output,
                ensure_ascii=False,
                indent=2,
            )
        return str(arquivo)

    [estrutura, origem] >> carga
    carga >> dimensoes
    dimensoes >> fato
    fato >> list(indicadores.values())
    fato >> qualidades
    gerar_evidencias(list(indicadores.values()), qualidades)


vendas()
