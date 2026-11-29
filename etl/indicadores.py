from datetime import date, datetime
from decimal import Decimal
import json
from uuid import UUID

from psycopg.rows import dict_row

from .conexao import BANCO_DW, BANCO_ETL, postgres

INDICADORES = {
    "kpi_01_margem_bruta": "",
    "kpi_02_variacao_anual": "ORDER BY ano, mes",
    "kpi_03_receita_por_territorio": "ORDER BY receita_um DESC",
    "kpi_04_ranking_vendedores": "ORDER BY posicao, vendedor",
    "kpi_05_top_produtos": "ORDER BY posicao, produto",
    "kpi_06_concentracao_clientes": "",
    "kpi_07_recompra": "",
    "kpi_08_tamanho_pedido": "ORDER BY canal",
    "kpi_09_prazo_envio": "ORDER BY canal",
    "kpi_10_cobertura_portfolio": "ORDER BY categoria",
}


def _json_value(value):
    if isinstance(value, (Decimal, UUID)):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Tipo não serializável: {type(value).__name__}")


def _serializavel(dados):
    return json.loads(json.dumps(dados, default=_json_value, ensure_ascii=False))


def kpi(nome):
    if nome not in INDICADORES:
        raise ValueError(f"Indicador desconhecido: {nome}")
    with postgres(BANCO_DW) as dw, dw.cursor(row_factory=dict_row) as cur:
        cur.execute(f"SELECT * FROM dw.{nome} {INDICADORES[nome]}")
        return _serializavel(cur.fetchall())


def auditoria(execucao_id):
    with postgres(BANCO_ETL) as etl, etl.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT * FROM etl.carga WHERE execucao_id = %s ORDER BY grupo",
            (UUID(str(execucao_id)),),
        )
        return _serializavel(cur.fetchall())
