"""Preparação explícita: restaura a origem, habilita o Change Tracking e cria as estruturas.

Estas funções alteram a origem ou os bancos e por isso só rodam na DAG de preparação.
Todas podem ser repetidas sem alterar dados já carregados.
"""

from pathlib import Path
import re

import pymssql

from .conexao import BANCO_DW, BANCO_ETL, nome_banco_origem, origem, postgres

SQL = Path(__file__).resolve().parent.parent / "sql"
BACKUP = "/var/opt/mssql/backup/AdventureWorks2016.bak"


def restaurar_origem():
    """Restaura o backup só se o banco ainda não existir (nunca usa REPLACE)."""
    nome = nome_banco_origem()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,60}", nome or ""):
        raise ValueError("Nome de banco de origem inválido.")
    conn = origem("master")
    try:
        cur = conn.cursor(as_dict=True)
        cur.execute("SELECT DB_ID(%s) id", (nome,))
        if cur.fetchone()["id"] is not None:
            return {"restauracao": "ignorada", "motivo": "banco já existente"}
        cur.execute("RESTORE FILELISTONLY FROM DISK=%s", (BACKUP,))
        arquivos = list(cur.fetchall())
        if len(arquivos) != 2 or {a["Type"] for a in arquivos} != {"D", "L"}:
            raise RuntimeError("Backup diferente do esperado; restauração não iniciada.")
        parametros = [BACKUP]
        for arquivo in arquivos:
            sufixo = ".mdf" if arquivo["Type"] == "D" else "_log.ldf"
            parametros += [arquivo["LogicalName"], f"/var/opt/mssql/data/{nome}{sufixo}"]
        cur.execute(
            f"RESTORE DATABASE [{nome}] FROM DISK=%s WITH MOVE %s TO %s, MOVE %s TO %s",
            tuple(parametros),
        )
        while cur.nextset():
            pass
    except pymssql.Error:
        raise RuntimeError(
            "Restauração falhou; confira backup, permissões e espaço disponível."
        ) from None
    finally:
        conn.close()
    return {"restauracao": "concluida", "banco": nome}


def preparar_origem():
    """Habilita Change Tracking e isolamento snapshot na origem (sql/origem.sql)."""
    conn = origem()
    try:
        cur = conn.cursor()
        cur.execute((SQL / "origem.sql").read_text(encoding="utf-8"))
        while cur.nextset():
            pass
    except pymssql.Error:
        raise RuntimeError(
            "Preparação da origem falhou; confira banco, tabelas e permissões."
        ) from None
    finally:
        conn.close()
    return {"change_tracking": "habilitado"}


def criar_estruturas():
    """Cria o banco DW e as estruturas: stage e controle no ETL; modelo estrela e KPIs no DW."""
    with postgres(BANCO_ETL) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (BANCO_DW,)).fetchone():
            conn.execute(f"CREATE DATABASE {BANCO_DW}")
    for database, arquivos in (
        (BANCO_ETL, ("stage.sql", "etl.sql")),
        (BANCO_DW, ("dw.sql", "kpis.sql")),
    ):
        with postgres(database) as conn, conn.transaction():
            for arquivo in arquivos:
                conn.execute((SQL / arquivo).read_text(encoding="utf-8"))
    return {"estrutura": "pronta"}
