"""Extrai alterações do SQL Server e grava somente na area stage."""

try:
    from .conexao import source_connection, target_connection
except ImportError:
    from conexao import source_connection, target_connection


def obter_watermark(target):
    target.execute(
        """
        INSERT INTO stage.etl_watermark (source_name)
        VALUES ('sales')
        ON CONFLICT (source_name) DO NOTHING
        """
    )
    row = target.execute(
        "SELECT last_modified_at FROM stage.etl_watermark WHERE source_name = 'sales'"
    ).fetchone()
    return row["last_modified_at"]


def atualizar_watermark(target, cutoff):
    target.execute(
        """
        UPDATE stage.etl_watermark
        SET last_modified_at = %s,
            updated_at = CURRENT_TIMESTAMP
        WHERE source_name = 'sales'
        """,
        (cutoff,),
    )


def limpar_stage(target):
    target.execute(
        """
        TRUNCATE stage.produto, stage.cliente, stage.territorio,
                 stage.vendedor, stage.pedido, stage.item
        """
    )


def sincronizar_stage(etl_config, dw_config):
    with target_connection(etl_config) as origin, target_connection(dw_config, "adventureworks_dw") as destino:
        tabelas = (
            "produto",
            "cliente",
            "territorio",
            "vendedor",
            "pedido",
            "item",
        )
        destino.execute(
            "TRUNCATE stage.produto, stage.cliente, stage.territorio, "
            "stage.vendedor, stage.pedido, stage.item"
        )
        for tabela in tabelas:
            rows = origin.execute(f"SELECT * FROM stage.{tabela}").fetchall()
            if not rows:
                continue
            colunas = list(rows[0].keys())
            placeholders = ", ".join(["%s"] * len(colunas))
            destinos = ", ".join(colunas)
            destino.cursor().executemany(
                f"INSERT INTO stage.{tabela} ({destinos}) VALUES ({placeholders})",
                [tuple(row.values()) for row in rows],
            )
        destino.commit()


def extrair(source_config=None, etl_config=None, dw_config=None):
    query = """
    SELECT h.SalesOrderID AS sales_order_id,
           d.SalesOrderDetailID AS sales_order_detail_id,
           h.OrderDate AS order_date, d.OrderQty AS order_qty,
           d.UnitPrice AS unit_price,
           d.UnitPriceDiscount AS unit_price_discount,
           p.ProductID AS product_id, p.Name AS product_name,
           p.ProductNumber AS product_number, p.Color AS color,
           p.StandardCost AS standard_cost, p.ListPrice AS list_price,
           p.Size AS size, p.Weight AS weight,
           pc.Name AS product_category, ps.Name AS product_subcategory,
           c.CustomerID AS customer_id, per.FirstName, per.LastName,
           CASE WHEN c.StoreID IS NULL THEN 'Pessoa' ELSE 'Loja' END AS customer_type,
           st.TerritoryID AS territory_id, st.Name AS territory_name,
           st.CountryRegionCode AS country_region, st.[Group] AS territory_group,
           sp.BusinessEntityID AS salesperson_id,
           sperson.FirstName AS salesperson_first_name,
           sperson.LastName AS salesperson_last_name,
           h.TaxAmt AS tax_amount, h.Freight AS freight_amount,
           h.TotalDue AS total_due,
           CASE WHEN d.ModifiedDate > h.ModifiedDate
                THEN d.ModifiedDate ELSE h.ModifiedDate END AS modified_at
    FROM Sales.SalesOrderDetail d
    JOIN Sales.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
    JOIN Production.Product p ON p.ProductID = d.ProductID
    LEFT JOIN Production.ProductSubcategory ps
        ON ps.ProductSubcategoryID = p.ProductSubcategoryID
    LEFT JOIN Production.ProductCategory pc
        ON pc.ProductCategoryID = ps.ProductCategoryID
    JOIN Sales.Customer c ON c.CustomerID = h.CustomerID
    LEFT JOIN Person.Person per ON per.BusinessEntityID = c.PersonID
    LEFT JOIN Sales.SalesTerritory st ON st.TerritoryID = h.TerritoryID
    LEFT JOIN Sales.SalesPerson sp ON sp.BusinessEntityID = h.SalesPersonID
    LEFT JOIN Person.Person sperson ON sperson.BusinessEntityID = sp.BusinessEntityID
    WHERE d.ModifiedDate > %s OR h.ModifiedDate > %s
    ORDER BY modified_at, d.SalesOrderID, d.SalesOrderDetailID
    """
    if dw_config is None:
        dw_config = etl_config

    with source_connection(source_config) as source, target_connection(etl_config) as target:
        cutoff = obter_watermark(target)
        source_cursor = source.cursor(as_dict=True)
        source_cursor.execute(query, (cutoff, cutoff))
        rows = source_cursor.fetchall()

        limpar_stage(target)
        if not rows:
            target.commit()
            if dw_config is not None:
                sincronizar_stage(etl_config, dw_config)
            return {"linhas": 0, "watermark": cutoff.isoformat()}

        produtos = {r["product_id"]: (
            r["product_id"], r["product_name"], r["product_number"], r["color"],
            r["product_subcategory"], r["product_category"], r["standard_cost"],
            r["list_price"], r["size"], r["weight"], r["product_id"] > 0,
        ) for r in rows}
        clientes = {r["customer_id"]: (
            r["customer_id"],
            " ".join(filter(None, (r["FirstName"], r["LastName"]))) or "Não informado",
            r["customer_type"], r["territory_name"],
        ) for r in rows}
        territorios = {r["territory_id"] or 0: (
            r["territory_id"] or 0, r["territory_name"] or "Sem território",
            r["country_region"], r["territory_group"],
        ) for r in rows}
        vendedores = {r["salesperson_id"]: (
            r["salesperson_id"],
            " ".join(filter(None, (r["salesperson_first_name"],
                                    r["salesperson_last_name"]))) or "Não informado",
        ) for r in rows if r["salesperson_id"] is not None}

        with target.cursor() as cur:
            cur.executemany(
                "INSERT INTO stage.produto VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                list(produtos.values()),
            )
            cur.executemany(
                "INSERT INTO stage.cliente VALUES (%s,%s,%s,%s)",
                list(clientes.values()),
            )
            cur.executemany(
                "INSERT INTO stage.territorio VALUES (%s,%s,%s,%s)",
                list(territorios.values()),
            )
            cur.executemany(
                "INSERT INTO stage.vendedor VALUES (%s,%s)",
                list(vendedores.values()),
            )
            pedidos = {r["sales_order_id"]: (
                r["sales_order_id"], r["order_date"].date(), r["customer_id"],
                r["territory_id"], r["salesperson_id"], r["tax_amount"],
                r["freight_amount"], r["total_due"], r["modified_at"],
            ) for r in rows}
            cur.executemany(
                """INSERT INTO stage.pedido
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                list(pedidos.values()),
            )
            cur.executemany(
                """INSERT INTO stage.item
                   VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                [
                    (r["sales_order_id"], r["sales_order_detail_id"], r["product_id"],
                     r["order_qty"], r["unit_price"], r["unit_price_discount"],
                     r["modified_at"])
                    for r in rows
                ],
            )
        nova_modificacao = max(r["modified_at"] for r in rows)
        atualizar_watermark(target, nova_modificacao)
        target.commit()

    if dw_config is not None:
        sincronizar_stage(etl_config, dw_config)
    return {"linhas": len(rows), "watermark": nova_modificacao.isoformat()}
