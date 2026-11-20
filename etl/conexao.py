"""Acesso compartilhado às bases."""

import os

import psycopg
import pymssql
from psycopg.rows import dict_row


def env(nome):
    valor = os.getenv(nome)
    if not valor:
        raise RuntimeError(f"Variável obrigatória ausente: {nome}")
    return valor


def source_connection(connection=None):
    if connection is not None:
        return pymssql.connect(
            server=f"{connection.host}:{connection.port}",
            user=connection.login,
            password=connection.password,
            database=connection.schema,
            login_timeout=30,
            timeout=120,
        )
    return pymssql.connect(
        server=f"{env('SOURCE_HOST')}:{env('SOURCE_PORT')}",
        user=env("SOURCE_USER"),
        password=env("MSSQL_SA_PASSWORD"),
        database=env("SOURCE_DB"),
        login_timeout=30,
        timeout=120,
    )


def target_connection(connection=None, database=None):
    if connection is not None:
        return psycopg.connect(
            host=connection.host,
            port=connection.port,
            dbname=database or connection.schema,
            user=connection.login,
            password=connection.password,
            row_factory=dict_row,
        )
    return psycopg.connect(
        host=env("PGHOST"),
        port=int(env("PGPORT")),
        dbname=env("PGDATABASE"),
        user=env("PGUSER"),
        password=env("PGPASSWORD"),
        row_factory=dict_row,
    )
