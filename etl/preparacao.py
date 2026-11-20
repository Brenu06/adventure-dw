"""Preparação inicial da origem e dos bancos PostgreSQL."""

import psycopg

try:
    from .conexao import source_connection, target_connection
except ImportError:
    from conexao import source_connection, target_connection


def preparar_origem(source_config=None):
    with source_connection(source_config) as source:
        cursor = source.cursor()
        cursor.execute(
            "SELECT 1 FROM sys.databases WHERE name = 'AdventureWorks2016'"
        )
        if cursor.fetchone():
            return {"restauracao": "banco ja existente"}

        cursor.execute(
            "RESTORE DATABASE [AdventureWorks2016] "
            "FROM DISK = '/var/opt/mssql/backup/AdventureWorks2016.bak'"
        )
        while cursor.nextset():
            pass
        source.commit()
        return {"restauracao": "concluida"}


def preparar_postgres(etl_config=None):
    from psycopg.rows import dict_row

    if etl_config is not None:
        connection = target_connection(etl_config)
    else:
        connection = target_connection()

    with connection as target:
        target.execute("SELECT 1")

    host = etl_config.host if etl_config is not None else None
    port = etl_config.port if etl_config is not None else None
    login = etl_config.login if etl_config is not None else None
    password = etl_config.password if etl_config is not None else None

    if etl_config is not None:
        with psycopg.connect(
            host=host,
            port=port,
            dbname="postgres",
            user=login,
            password=password,
            autocommit=True,
        ) as postgres:
            with postgres.cursor() as cursor:
                cursor.execute(
                    "SELECT 1 FROM pg_database WHERE datname = 'adventureworks_dw'"
                )
                if cursor.fetchone() is None:
                    cursor.execute("CREATE DATABASE adventureworks_dw")
    return {"banco_dw": "pronto"}
