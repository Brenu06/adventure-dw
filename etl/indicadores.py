"""Consulta os indicadores definidos em SQL."""

from decimal import Decimal
from pathlib import Path

try:
    from .conexao import target_connection
except ImportError:
    from conexao import target_connection


ROOT = Path(__file__).resolve().parent.parent
KPI_FILE = ROOT / "sql" / "kpis.sql"

VIEWS = (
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


def _json_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _criar_views(target):
    target.execute(KPI_FILE.read_text(encoding="utf-8"))


def kpi(nome, target_config=None, database=None):
    if nome not in VIEWS:
        raise ValueError(f"Indicador desconhecido: {nome}")
    with target_connection(target_config, database) as target:
        _criar_views(target)
        rows = target.execute(f"SELECT * FROM dw.{nome}")
        return [
            {chave: _json_value(valor) for chave, valor in row.items()}
            for row in rows
        ]
