"""Preparação inicial e semanal da origem e dos bancos."""

from datetime import datetime, timedelta, timezone

from airflow.sdk import TaskGroup, dag, task


def conexoes_preparacao():
    from airflow.sdk import Connection

    conexoes = {}
    for conn_id, tipo in (
        ("adventureworks_source", "mssql"),
        ("adventureworks_etl", "postgres"),
    ):
        connection = Connection.get(conn_id)
        if connection.conn_type != tipo:
            raise RuntimeError(f"Connection {conn_id} deve ser do tipo {tipo}.")
        if not all((connection.host, connection.port, connection.schema,
                    connection.login, connection.password)):
            raise RuntimeError(f"Connection incompleta: {conn_id}.")
        conexoes[conn_id] = connection
    return conexoes["adventureworks_source"], conexoes["adventureworks_etl"]


@dag(
    dag_id="adventureworks_preparacao",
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
)
def preparacao():
    with TaskGroup("preparacao", tooltip="Restaura e cria os bancos"):
        @task(task_id="restaurar_origem")
        def restaurar_origem():
            from etl import preparar_origem

            source, _ = conexoes_preparacao()
            return preparar_origem(source)

        @task(task_id="criar_banco_dw")
        def criar_banco_dw():
            from etl import preparar_postgres

            _, etl = conexoes_preparacao()
            return preparar_postgres(etl)

        @task(task_id="criar_estruturas")
        def criar_estruturas():
            from etl import init

            _, etl = conexoes_preparacao()
            return init(etl, etl)

        origem = restaurar_origem()
        postgres = criar_banco_dw()
        estruturas = criar_estruturas()
        [origem, postgres] >> estruturas


preparacao()
