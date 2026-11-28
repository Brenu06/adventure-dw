"""Preparação explícita da origem e dos bancos (uma vez e depois semanalmente).

Restaura o AdventureWorks se ele não existir, habilita o Change Tracking e cria as
estruturas nos bancos ETL e DW. Repetir a DAG não altera os dados já carregados.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import TaskGroup, dag, task


@dag(
    dag_id="adventureworks_preparacao",
    # Domingo às 19h de Brasília (22h UTC), antes da carga diária.
    schedule="0 22 * * 0",
    start_date=datetime(2026, 10, 21, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["adventureworks", "preparacao"],
    doc_md=__doc__,
)
def preparacao():
    with TaskGroup("origem", tooltip="SQL Server: restauração e Change Tracking"):

        @task(task_id="restaurar_origem")
        def restaurar_origem():
            from etl import restaurar_origem as restaurar

            return restaurar()

        @task(task_id="habilitar_change_tracking")
        def habilitar_change_tracking():
            from etl import preparar_origem

            return preparar_origem()

        restaurar_origem() >> habilitar_change_tracking()

    with TaskGroup("destino", tooltip="PostgreSQL: banco DW, stage, controle e modelo estrela"):

        @task(task_id="criar_estruturas")
        def criar_estruturas():
            from etl import criar_estruturas as criar

            return criar()

        criar_estruturas()


preparacao()
