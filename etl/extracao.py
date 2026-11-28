"""Extração incremental: origem (Change Tracking) -> stage no banco ETL.

É a única parte do pipeline que acessa o banco de produção. Cada grupo lê só as
chaves alteradas desde o seu checkpoint, por chave primária e dentro de um
snapshot, e grava as linhas no formato da stage. Regras de negócio ficam na carga.
"""

from uuid import UUID

from psycopg.rows import dict_row

from .conexao import BANCO_ETL, postgres, snapshot

# Cada grupo tem: as tabelas monitoradas, as chaves afetadas (carga completa ou
# incremental) e a consulta que monta cada tabela da stage. %(versao)s é o
# checkpoint do grupo. Chave sem linha na origem (LEFT JOIN nulo) = exclusão ('D').
GRUPOS = {
    "produto": {
        "tabelas": ("Production.Product", "Production.ProductSubcategory", "Production.ProductCategory"),
        "chaves": [(
            "chaves", "id",
            "SELECT ProductID id, 'I' op FROM Production.Product",
            """SELECT ct.ProductID id, ct.SYS_CHANGE_OPERATION op
               FROM CHANGETABLE(CHANGES Production.Product, %(versao)s) ct
               UNION ALL
               SELECT p.ProductID, 'U' FROM Production.Product p
               JOIN CHANGETABLE(CHANGES Production.ProductSubcategory, %(versao)s) ct
                 ON ct.ProductSubcategoryID = p.ProductSubcategoryID
               UNION ALL
               SELECT p.ProductID, 'U' FROM Production.Product p
               JOIN Production.ProductSubcategory s ON s.ProductSubcategoryID = p.ProductSubcategoryID
               JOIN CHANGETABLE(CHANGES Production.ProductCategory, %(versao)s) ct
                 ON ct.ProductCategoryID = s.ProductCategoryID""",
        )],
        "stage": {
            # StandardCost e ListPrice alimentam os indicadores de margem.
            "produto": """
                SELECT CASE WHEN p.ProductID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.id product_id, p.Name name, p.ProductNumber product_number, p.Color color,
                       p.StandardCost standard_cost, p.ListPrice list_price,
                       s.Name subcategoria, c.Name categoria
                FROM #chaves k
                LEFT JOIN Production.Product p ON p.ProductID = k.id
                LEFT JOIN Production.ProductSubcategory s ON s.ProductSubcategoryID = p.ProductSubcategoryID
                LEFT JOIN Production.ProductCategory c ON c.ProductCategoryID = s.ProductCategoryID""",
        },
    },
    "cliente": {
        "tabelas": ("Sales.Customer", "Person.Person", "Sales.Store"),
        "chaves": [(
            "chaves", "id",
            "SELECT CustomerID id, 'I' op FROM Sales.Customer",
            """SELECT ct.CustomerID id, ct.SYS_CHANGE_OPERATION op
               FROM CHANGETABLE(CHANGES Sales.Customer, %(versao)s) ct
               UNION ALL
               SELECT c.CustomerID, 'U' FROM Sales.Customer c
               JOIN CHANGETABLE(CHANGES Person.Person, %(versao)s) ct ON ct.BusinessEntityID = c.PersonID
               UNION ALL
               SELECT c.CustomerID, 'U' FROM Sales.Customer c
               JOIN CHANGETABLE(CHANGES Sales.Store, %(versao)s) ct ON ct.BusinessEntityID = c.StoreID""",
        )],
        "stage": {
            "cliente": """
                SELECT CASE WHEN c.CustomerID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.id customer_id, c.PersonID person_id, c.StoreID store_id,
                       p.FirstName first_name, p.MiddleName middle_name, p.LastName last_name,
                       s.Name store_name
                FROM #chaves k
                LEFT JOIN Sales.Customer c ON c.CustomerID = k.id
                LEFT JOIN Person.Person p ON p.BusinessEntityID = c.PersonID
                LEFT JOIN Sales.Store s ON s.BusinessEntityID = c.StoreID""",
        },
    },
    "territorio": {
        "tabelas": ("Sales.SalesTerritory",),
        "chaves": [(
            "chaves", "id",
            "SELECT TerritoryID id, 'I' op FROM Sales.SalesTerritory",
            """SELECT ct.TerritoryID id, ct.SYS_CHANGE_OPERATION op
               FROM CHANGETABLE(CHANGES Sales.SalesTerritory, %(versao)s) ct""",
        )],
        "stage": {
            "territorio": """
                SELECT CASE WHEN t.TerritoryID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.id territory_id, t.Name name, t.CountryRegionCode country_region_code,
                       t.[Group] grupo
                FROM #chaves k
                LEFT JOIN Sales.SalesTerritory t ON t.TerritoryID = k.id""",
        },
    },
    "vendedor": {
        "tabelas": ("Sales.SalesPerson", "Person.Person"),
        "chaves": [(
            "chaves", "id",
            "SELECT BusinessEntityID id, 'I' op FROM Sales.SalesPerson",
            """SELECT ct.BusinessEntityID id, ct.SYS_CHANGE_OPERATION op
               FROM CHANGETABLE(CHANGES Sales.SalesPerson, %(versao)s) ct
               UNION ALL
               SELECT s.BusinessEntityID, 'U' FROM Sales.SalesPerson s
               JOIN CHANGETABLE(CHANGES Person.Person, %(versao)s) ct
                 ON ct.BusinessEntityID = s.BusinessEntityID""",
        )],
        "stage": {
            "vendedor": """
                SELECT CASE WHEN s.BusinessEntityID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.id business_entity_id, p.FirstName first_name, p.MiddleName middle_name,
                       p.LastName last_name
                FROM #chaves k
                LEFT JOIN Sales.SalesPerson s ON s.BusinessEntityID = k.id
                LEFT JOIN Person.Person p ON p.BusinessEntityID = s.BusinessEntityID""",
        },
    },
    # Cabeçalho e itens no mesmo grupo (mesmo snapshot): todo item alterado chega
    # à stage junto com o cabeçalho atual do seu pedido.
    "vendas": {
        "tabelas": ("Sales.SalesOrderHeader", "Sales.SalesOrderDetail"),
        "chaves": [
            (
                "itens", "pedido, item",
                "SELECT SalesOrderID pedido, SalesOrderDetailID item, 'I' op FROM Sales.SalesOrderDetail",
                """SELECT ct.SalesOrderID pedido, ct.SalesOrderDetailID item, ct.SYS_CHANGE_OPERATION op
                   FROM CHANGETABLE(CHANGES Sales.SalesOrderDetail, %(versao)s) ct""",
            ),
            (
                "pedidos", "id",
                "SELECT SalesOrderID id, 'I' op FROM Sales.SalesOrderHeader",
                """SELECT ct.SalesOrderID id, ct.SYS_CHANGE_OPERATION op
                   FROM CHANGETABLE(CHANGES Sales.SalesOrderHeader, %(versao)s) ct
                   UNION ALL
                   SELECT pedido, 'U' FROM #itens""",
            ),
        ],
        "stage": {
            "pedido": """
                SELECT CASE WHEN h.SalesOrderID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.id sales_order_id, CAST(h.OrderDate AS date) order_date,
                       CAST(h.DueDate AS date) due_date, CAST(h.ShipDate AS date) ship_date,
                       h.CustomerID customer_id, h.TerritoryID territory_id,
                       h.SalesPersonID sales_person_id, h.OnlineOrderFlag online_order_flag, h.Status status
                FROM #pedidos k
                LEFT JOIN Sales.SalesOrderHeader h ON h.SalesOrderID = k.id""",
            "item": """
                SELECT CASE WHEN d.SalesOrderDetailID IS NULL THEN 'D' WHEN k.op = 'I' THEN 'I' ELSE 'U' END operacao,
                       k.pedido sales_order_id, k.item sales_order_detail_id, d.ProductID product_id,
                       d.OrderQty order_qty, d.UnitPrice unit_price,
                       d.UnitPriceDiscount unit_price_discount, d.LineTotal line_total
                FROM #itens k
                LEFT JOIN Sales.SalesOrderDetail d
                  ON d.SalesOrderID = k.pedido AND d.SalesOrderDetailID = k.item""",
        },
    },
}


def estado(cur, grupo, anterior=None, identidade=None):
    """Versão atual e identidade das tabelas do grupo, conferidas contra o checkpoint."""
    inicios = []
    for tabela in GRUPOS[grupo]["tabelas"]:
        cur.execute(
            """SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(%s)),
                      (SELECT begin_version FROM sys.change_tracking_tables
                       WHERE object_id = OBJECT_ID(%s))""",
            (tabela, tabela),
        )
        minimo, inicio = cur.fetchone()
        if minimo is None or inicio is None:
            raise RuntimeError("Change Tracking ausente. Execute a DAG adventureworks_preparacao.")
        if anterior is not None and anterior < minimo:
            raise RuntimeError(
                f"Checkpoint de {grupo} expirado: apague a linha do grupo em etl.controle "
                "para forçar uma nova carga completa."
            )
        inicios.append(str(inicio))
    cur.execute("SELECT CHANGE_TRACKING_CURRENT_VERSION()")
    versao = cur.fetchone()[0]
    if versao is None or (anterior is not None and anterior > versao):
        raise RuntimeError(f"Versão da origem incompatível com o checkpoint de {grupo}.")
    cur.execute(
        """SELECT CONVERT(nvarchar(128), value) FROM sys.extended_properties
           WHERE class = 0 AND name = N'DWSourceEpoch'"""
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Origem sem identificação. Execute a DAG adventureworks_preparacao.")
    atual = "|".join([row[0], *inicios])
    if identidade is not None and atual != identidade:
        raise RuntimeError(
            f"A identidade da origem mudou ({grupo}): a origem foi restaurada ou recriada."
        )
    return {"versao": versao, "identidade": atual}


def ler_origem(grupo, anterior=None, identidade=None):
    """Lê o grupo em um único snapshot. Sem checkpoint, lê todas as chaves."""
    definicao = GRUPOS[grupo]
    with snapshot() as cur:
        lote = estado(cur, grupo, anterior, identidade)
        # 1. Chaves afetadas, sem duplicatas (MIN prioriza D < I < U).
        for nome, colunas, completa, incremental in definicao["chaves"]:
            consulta = completa if anterior is None else incremental
            cur.execute(
                f"SELECT {colunas}, MIN(op) op INTO #{nome} FROM ({consulta}) x GROUP BY {colunas}",
                None if anterior is None else {"versao": anterior},
            )
        # 2. Linhas atuais dessas chaves, no formato da stage.
        lote["tabelas"] = {}
        for tabela, consulta in definicao["stage"].items():
            cur.execute(consulta)
            colunas = [c[0] for c in cur.description]
            lote["tabelas"][tabela] = (colunas, cur.fetchall())
    return lote


def checkpoint(conn, grupo):
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT * FROM etl.controle WHERE grupo = %s", (grupo,))
        return cur.fetchone()


def extrair(grupo, execucao_id):
    """Origem -> stage de um grupo. A stage do grupo é trocada em uma única transação."""
    with postgres(BANCO_ETL) as conn:
        state = checkpoint(conn, grupo)
        anterior = state["versao"] if state else None
        lote = ler_origem(grupo, anterior, state["identidade_origem"] if state else None)
        linhas = 0
        with conn.transaction():
            # Impede duas extrações do mesmo grupo ao mesmo tempo.
            conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("stage:" + grupo,))
            with conn.cursor() as cur:
                for tabela, (colunas, rows) in lote["tabelas"].items():
                    cur.execute(f"TRUNCATE stage.{tabela}")
                    with cur.copy(f"COPY stage.{tabela} ({','.join(colunas)}) FROM STDIN") as copy:
                        for row in rows:
                            copy.write_row(row)
                    linhas += len(rows)
            conn.execute(
                """INSERT INTO stage.lote(grupo, execucao_id, versao_de, versao_ate, identidade_origem, linhas)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (grupo) DO UPDATE SET execucao_id = EXCLUDED.execucao_id,
                       versao_de = EXCLUDED.versao_de, versao_ate = EXCLUDED.versao_ate,
                       identidade_origem = EXCLUDED.identidade_origem, linhas = EXCLUDED.linhas,
                       extraido_em = now()""",
                (grupo, UUID(str(execucao_id)), anterior, lote["versao"], lote["identidade"], linhas),
            )
    return {
        "grupo": grupo,
        "modo": "completa" if anterior is None else "incremental",
        "versao_de": anterior,
        "versao_ate": lote["versao"],
        "linhas_stage": {t: len(r) for t, (_, r) in lote["tabelas"].items()},
    }
