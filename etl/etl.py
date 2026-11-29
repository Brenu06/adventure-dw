from pathlib import Path

from .conexao import BANCO_DW, BANCO_ETL, postgres, snapshot
from .extracao import GRUPOS, checkpoint, estado

SQL = Path(__file__).resolve().parent.parent / "sql"

CARGAS = {
    "dim_produto": ("produto", ("produto",)),
    "dim_cliente": ("cliente", ("cliente",)),
    "dim_territorio": ("territorio", ("territorio",)),
    "dim_vendedor": ("vendedor", ("vendedor",)),
    "dim_data": (None, ("pedido",)),
    "fato_venda": ("vendas", ("pedido", "item")),
}


def verificar_origem():
    with postgres(BANCO_ETL) as conn:
        estados = {g: checkpoint(conn, g) for g in GRUPOS}
    resultado = {}
    with snapshot() as cur:
        for grupo, state in estados.items():
            fonte = estado(
                cur,
                grupo,
                state["versao"] if state else None,
                state["identidade_origem"] if state else None,
            )
            resultado[grupo] = {
                "checkpoint": state["versao"] if state else None,
                "versao_origem": fonte["versao"],
            }
    return {"pronto": True, "grupos": resultado}


def _copiar_stage(etl, dw, tabela):
    colunas = etl.execute(
        """SELECT quote_ident(attname) || ' ' || format_type(atttypid, atttypmod)
           FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped
           ORDER BY attnum""",
        (f"stage.{tabela}",),
    ).fetchall()
    dw.execute(
        f"CREATE TEMP TABLE stage_{tabela} ({', '.join(c[0] for c in colunas)}) ON COMMIT DROP"
    )
    with etl.cursor() as saida, dw.cursor() as entrada:
        with saida.copy(f"COPY stage.{tabela} TO STDOUT") as leitura, entrada.copy(
            f"COPY stage_{tabela} FROM STDIN"
        ) as escrita:
            for bloco in leitura:
                escrita.write(bloco)
    dw.execute(f"ANALYZE stage_{tabela}")


def carregar(carga):
    grupo, tabelas = CARGAS[carga]
    with postgres(BANCO_ETL) as etl, postgres(BANCO_DW) as dw:
        with dw.transaction():
            for tabela in ("lote", *tabelas):
                _copiar_stage(etl, dw, tabela)
            cur = dw.execute((SQL / "carga" / f"{carga}.sql").read_text(encoding="utf-8"))
            gravadas = None
            while True:
                if cur.description:
                    gravadas = cur.fetchone()[0]
                if not cur.nextset():
                    break
        if grupo:
            etl.execute("SELECT etl.registrar_carga(%s, %s)", (grupo, gravadas))
    return {"carga": carga, "linhas_gravadas": gravadas}
