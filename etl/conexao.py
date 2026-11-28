"""Acesso aos bancos a partir das Connections cadastradas no Airflow.

O código nunca lê senhas de arquivos ou variáveis de ambiente: usa apenas os IDs
das Connections. As mensagens de erro não expõem host, usuário ou senha.
"""

from contextlib import contextmanager

from airflow.sdk import Connection
import psycopg
import pymssql

# Origem OLTP (SQL Server) e servidor PostgreSQL com os bancos ETL e DW.
ORIGEM = "adventureworks_source"
ETL = "adventureworks_etl"
BANCO_ETL = "adventureworks_etl"
BANCO_DW = "adventureworks_dw"


def _connection(conn_id, tipo):
    c = Connection.get(conn_id)
    if c.conn_type != tipo:
        raise RuntimeError(f"A Connection {conn_id} deve ser do tipo {tipo}.")
    if not all((c.host, c.port, c.schema, c.login, c.password)):
        raise RuntimeError(f"Connection incompleta: {conn_id}.")
    return c


def nome_banco_origem():
    return _connection(ORIGEM, "mssql").schema


def origem(database=None):
    """Conexão com o SQL Server. Sem `database`, usa o banco da Connection."""
    c = _connection(ORIGEM, "mssql")
    try:
        return pymssql.connect(
            server=c.host,
            port=c.port,
            user=c.login,
            password=c.password,
            database=database or c.schema,
            charset="UTF-8",
            autocommit=True,
            login_timeout=15,
            timeout=180,
        )
    except pymssql.Error:
        raise RuntimeError("Não foi possível conectar ao SQL Server; confira a Connection.") from None


@contextmanager
def snapshot():
    """Transação de leitura em isolamento SNAPSHOT: estado consistente, sem bloquear a origem."""
    conn = origem()
    try:
        cur = conn.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION;")
        yield cur
        cur.execute("COMMIT TRANSACTION;")
    except pymssql.Error:
        raise RuntimeError(
            "Leitura no SQL Server falhou; confira permissões, tabelas e isolamento snapshot."
        ) from None
    finally:
        # Fechar a conexão também desfaz uma leitura interrompida.
        conn.close()


@contextmanager
def postgres(database):
    """Conexão autocommit com um dos bancos do servidor PostgreSQL (ETL ou DW)."""
    c = _connection(ETL, "postgres")
    try:
        with psycopg.connect(
            host=c.host,
            port=c.port,
            dbname=database,
            user=c.login,
            password=c.password,
            autocommit=True,
            connect_timeout=15,
        ) as conn:
            yield conn
    except psycopg.Error as exc:
        detalhe = getattr(getattr(exc, "diag", None), "message_primary", None)
        raise RuntimeError(
            "Operação PostgreSQL falhou" + (f": {detalhe}" if detalhe else ".")
        ) from None
