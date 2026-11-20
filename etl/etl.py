"""Coordenacao curta da carga AdventureWorks."""

from pathlib import Path

try:
    from .conexao import target_connection
    from .extracao import extrair
    from .indicadores import kpi
except ImportError:
    from conexao import target_connection
    from extracao import extrair
    from indicadores import kpi


ROOT = Path(__file__).resolve().parent.parent
SQL = ROOT / "sql"


def executar_sql(relativo, target_config=None, database=None):
    texto = (SQL / relativo).read_text(encoding="utf-8")
    with target_connection(target_config, database) as target, target.transaction():
        target.execute(texto)


def init(etl_config=None, dw_config=None):
    executar_sql("stage.sql", etl_config, "adventureworks_etl")
    executar_sql("stage.sql", dw_config, "adventureworks_dw")
    executar_sql("dw.sql", dw_config, "adventureworks_dw")
    executar_sql("kpis.sql", dw_config, "adventureworks_dw")
    return {"estrutura": "pronta"}


def run():
    extracao = extrair()
    if extracao["linhas"] == 0:
        return extracao

    cargas = (
        "carga/dim_produto.sql",
        "carga/dim_cliente.sql",
        "carga/dim_territorio.sql",
        "carga/dim_vendedor.sql",
        "carga/dim_data.sql",
        "carga/fato_venda.sql",
    )
    for carga in cargas:
        executar_sql(carga)

    for qualidade in (
        "qualidade/cabecalhos.sql",
        "qualidade/datas.sql",
        "qualidade/checkpoints.sql",
    ):
        executar_sql(qualidade)
    return extracao


if __name__ == "__main__":
    print(run())
