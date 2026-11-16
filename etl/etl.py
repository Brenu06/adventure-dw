"""ETL incremental AdventureWorks -> PostgreSQL."""

import os
from datetime import date, timedelta
from decimal import Decimal

import pymssql
import psycopg
from psycopg.rows import dict_row


SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "..", "sql", "01_dw_schema.sql")


def env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variável de ambiente obrigatória ausente: {name}")
    return value


def source_connection():
    return pymssql.connect(
        server=f"{env('SOURCE_HOST')}:{os.getenv('SOURCE_PORT', '1433')}",
        user=env("SOURCE_USER"),
        password=env("MSSQL_SA_PASSWORD"),
        database=env("SOURCE_DB"),
        login_timeout=30,
        timeout=120,
    )


def target_connection():
    return psycopg.connect(
        host=env("PGHOST"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=env("PGDATABASE"),
        user=env("PGUSER"),
        password=env("PGPASSWORD"),
        row_factory=dict_row,
    )


def execute_schema(connection) -> None:
    with open(SCHEMA_FILE, encoding="utf-8") as file:
        connection.execute(file.read())


def ensure_dates(connection, start: date, end: date) -> None:
    current = start
    while current <= end:
        connection.execute(
            """
            INSERT INTO dw.dim_date
                (date_key, full_date, year, quarter, month, month_name,
                 day, day_of_week, day_name, is_weekend)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO NOTHING
            """,
            (
                int(current.strftime("%Y%m%d")), current, current.year,
                (current.month - 1) // 3 + 1, current.month,
                current.strftime("%B"), current.day, current.isoweekday(),
                current.strftime("%A"), current.weekday() >= 5,
            ),
        )
        current += timedelta(days=1)


KPI_QUERIES = {
    "receita_liquida_mensal": """
        SELECT d.year, d.month, d.month_name,
               SUM(f.net_amount) AS receita_liquida
        FROM dw.fact_sales f
        JOIN dw.dim_date d ON d.date_key = f.order_date_key
        GROUP BY d.year, d.month, d.month_name
        ORDER BY d.year, d.month
    """,
    "ticket_medio": """
        SELECT AVG(total_pedido) AS ticket_medio
        FROM (
            SELECT sales_order_id, MAX(total_due) AS total_pedido
            FROM dw.fact_sales GROUP BY sales_order_id
        ) pedidos
    """,
    "pedidos_por_territorio": """
        SELECT t.territory_name, COUNT(DISTINCT f.sales_order_id) AS quantidade_pedidos
        FROM dw.fact_sales f
        JOIN dw.dim_territory t ON t.territory_key = f.territory_key
        GROUP BY t.territory_name ORDER BY quantidade_pedidos DESC
    """,
    "margem_por_categoria": """
        SELECT p.product_category,
               SUM(f.net_amount - (f.order_qty * p.standard_cost)) AS margem_estimada
        FROM dw.fact_sales f
        JOIN dw.dim_product p ON p.product_key = f.product_key
        GROUP BY p.product_category ORDER BY margem_estimada DESC
    """,
    "desconto_medio_por_produto": """
        SELECT p.product_name, AVG(f.unit_price_discount) AS desconto_medio
        FROM dw.fact_sales f
        JOIN dw.dim_product p ON p.product_key = f.product_key
        GROUP BY p.product_name ORDER BY desconto_medio DESC
    """,
    "unidades_por_produto": """
        SELECT p.product_name, SUM(f.order_qty) AS unidades_vendidas
        FROM dw.fact_sales f
        JOIN dw.dim_product p ON p.product_key = f.product_key
        GROUP BY p.product_name ORDER BY unidades_vendidas DESC LIMIT 10
    """,
    "participacao_por_categoria": """
        SELECT p.product_category, SUM(f.net_amount) AS receita_categoria,
               100 * SUM(f.net_amount) /
               NULLIF(SUM(SUM(f.net_amount)) OVER (), 0) AS participacao_percentual
        FROM dw.fact_sales f
        JOIN dw.dim_product p ON p.product_key = f.product_key
        GROUP BY p.product_category ORDER BY receita_categoria DESC
    """,
    "crescimento_mensal": """
        WITH mensal AS (
            SELECT d.year, d.month, SUM(f.net_amount) AS receita
            FROM dw.fact_sales f
            JOIN dw.dim_date d ON d.date_key = f.order_date_key
            GROUP BY d.year, d.month
        )
        SELECT year, month, receita,
               receita - LAG(receita) OVER (ORDER BY year, month) AS variacao_absoluta,
               100 * (receita / NULLIF(LAG(receita) OVER (ORDER BY year, month), 0) - 1)
                   AS crescimento_percentual
        FROM mensal ORDER BY year, month
    """,
    "receita_por_vendedor": """
        SELECT COALESCE(s.salesperson_name, 'Sem vendedor') AS vendedor,
               SUM(f.net_amount) AS receita
        FROM dw.fact_sales f
        LEFT JOIN dw.dim_salesperson s ON s.salesperson_key = f.salesperson_key
        GROUP BY s.salesperson_name ORDER BY receita DESC
    """,
    "taxa_de_desconto": """
        SELECT 100 * SUM(discount_amount) / NULLIF(SUM(gross_amount), 0)
                   AS taxa_desconto_percentual
        FROM dw.fact_sales
    """,
}


def _json_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def kpis() -> dict:
    """Calcula os dez indicadores diretamente sobre o esquema estrela."""
    with target_connection() as target:
        return {
            nome: [
                {chave: _json_value(valor) for chave, valor in row.items()}
                for row in target.execute(consulta)
            ]
            for nome, consulta in KPI_QUERIES.items()
        }


def kpi(nome: str) -> list[dict]:
    """Calcula somente um indicador, permitindo execução paralela na DAG."""
    if nome not in KPI_QUERIES:
        raise ValueError(f"Indicador desconhecido: {nome}")
    with target_connection() as target:
        return [
            {chave: _json_value(valor) for chave, valor in row.items()}
            for row in target.execute(KPI_QUERIES[nome])
        ]


def run() -> int:
    with source_connection() as source, target_connection() as target:
        execute_schema(target)
        watermark = target.execute(
            """
            INSERT INTO dw.etl_watermark (source_name)
            VALUES ('sales')
            ON CONFLICT (source_name) DO NOTHING
            RETURNING last_modified_at
            """
        ).fetchone()
        if watermark is None:
            watermark = target.execute(
                "SELECT last_modified_at FROM dw.etl_watermark WHERE source_name = 'sales'"
            ).fetchone()
        cutoff = watermark["last_modified_at"]

        query = """
        SELECT h.SalesOrderID AS sales_order_id,
               d.SalesOrderDetailID AS sales_order_detail_id,
               h.OrderDate AS order_date,
               d.OrderQty AS order_qty, d.UnitPrice AS unit_price,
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
               h.SubTotal AS subtotal, h.TaxAmt AS tax_amount,
               h.Freight AS freight_amount, h.TotalDue AS total_due,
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
        source_cursor = source.cursor(as_dict=True)
        source_cursor.execute(query, (cutoff, cutoff))
        rows = source_cursor.fetchall()
        if not rows:
            target.commit()
            return 0

        dates = [row["order_date"].date() for row in rows]
        ensure_dates(target, min(dates), max(dates))
        product_rows = {
            row["product_id"]: (
                row["product_id"], row["product_name"], row["product_number"],
                row["color"], row["product_subcategory"], row["product_category"],
                row["standard_cost"], row["list_price"], row["size"], row["weight"],
                row["product_id"] > 0,
            )
            for row in rows
        }
        customer_rows = {
            row["customer_id"]: (
                row["customer_id"],
                " ".join(filter(None, (row["FirstName"], row["LastName"]))) or "Não informado",
                row["customer_type"], row["territory_name"],
            )
            for row in rows
        }
        territory_rows = {
            row["territory_id"] or 0: (
                row["territory_id"] or 0, row["territory_name"] or "Sem território",
                row["country_region"], row["territory_group"],
            )
            for row in rows
        }
        salesperson_rows = {
            row["salesperson_id"]: (
                row["salesperson_id"],
                " ".join(filter(None, (row["salesperson_first_name"],
                                        row["salesperson_last_name"]))) or "Não informado",
            )
            for row in rows if row["salesperson_id"] is not None
        }
        with target.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO dw.dim_product
                    (product_id, product_name, product_number, color,
                     product_subcategory, product_category, standard_cost,
                     list_price, size, weight, is_active)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (product_id) DO UPDATE SET
                    product_name = EXCLUDED.product_name,
                    product_number = EXCLUDED.product_number,
                    color = EXCLUDED.color,
                    product_subcategory = EXCLUDED.product_subcategory,
                    product_category = EXCLUDED.product_category,
                    standard_cost = EXCLUDED.standard_cost,
                    list_price = EXCLUDED.list_price,
                    size = EXCLUDED.size, weight = EXCLUDED.weight,
                    is_active = EXCLUDED.is_active
                """, list(product_rows.values()),
            )
            cursor.executemany(
                """
                INSERT INTO dw.dim_customer
                    (customer_id, customer_name, customer_type, territory_name)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    customer_name = EXCLUDED.customer_name,
                    customer_type = EXCLUDED.customer_type,
                    territory_name = EXCLUDED.territory_name
                """, list(customer_rows.values()),
            )
            cursor.executemany(
                """
                INSERT INTO dw.dim_territory
                    (territory_id, territory_name, country_region, territory_group)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (territory_id) DO UPDATE SET
                    territory_name = EXCLUDED.territory_name,
                    country_region = EXCLUDED.country_region,
                    territory_group = EXCLUDED.territory_group
                """, list(territory_rows.values()),
            )
            cursor.executemany(
                """
                INSERT INTO dw.dim_salesperson (salesperson_id, salesperson_name)
                VALUES (%s, %s)
                ON CONFLICT (salesperson_id) DO UPDATE SET
                    salesperson_name = EXCLUDED.salesperson_name
                """, list(salesperson_rows.values()),
            )
        product_keys = {
            row["product_id"]: row["product_key"]
            for row in target.execute("SELECT product_id, product_key FROM dw.dim_product")
        }
        customer_keys = {
            row["customer_id"]: row["customer_key"]
            for row in target.execute("SELECT customer_id, customer_key FROM dw.dim_customer")
        }
        territory_keys = {
            row["territory_id"]: row["territory_key"]
            for row in target.execute("SELECT territory_id, territory_key FROM dw.dim_territory")
        }
        salesperson_keys = {
            row["salesperson_id"]: row["salesperson_key"]
            for row in target.execute(
                "SELECT salesperson_id, salesperson_key FROM dw.dim_salesperson"
            )
        }
        fact_rows = []
        for row in rows:
            gross = row["order_qty"] * row["unit_price"]
            discount = gross * row["unit_price_discount"]
            fact_rows.append((
                row["sales_order_id"], row["sales_order_detail_id"],
                int(row["order_date"].strftime("%Y%m%d")),
                product_keys[row["product_id"]], customer_keys[row["customer_id"]],
                salesperson_keys.get(row["salesperson_id"]),
                territory_keys[row["territory_id"] or 0], row["order_qty"],
                row["unit_price"], row["unit_price_discount"], gross, discount,
                gross - discount, row["tax_amount"], row["freight_amount"],
                row["total_due"], row["modified_at"],
            ))
        with target.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO dw.fact_sales
                    (sales_order_id, sales_order_detail_id, order_date_key,
                     product_key, customer_key, salesperson_key, territory_key,
                     order_qty, unit_price, unit_price_discount, gross_amount,
                     discount_amount, net_amount, tax_amount, freight_amount,
                     total_due, modified_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s)
                ON CONFLICT (sales_order_id, sales_order_detail_id) DO UPDATE SET
                    order_date_key = EXCLUDED.order_date_key,
                    product_key = EXCLUDED.product_key, customer_key = EXCLUDED.customer_key,
                    salesperson_key = EXCLUDED.salesperson_key,
                    territory_key = EXCLUDED.territory_key, order_qty = EXCLUDED.order_qty,
                    unit_price = EXCLUDED.unit_price,
                    unit_price_discount = EXCLUDED.unit_price_discount,
                    gross_amount = EXCLUDED.gross_amount,
                    discount_amount = EXCLUDED.discount_amount,
                    net_amount = EXCLUDED.net_amount, tax_amount = EXCLUDED.tax_amount,
                    freight_amount = EXCLUDED.freight_amount,
                    total_due = EXCLUDED.total_due, modified_at = EXCLUDED.modified_at
                """, fact_rows,
            )
        latest = max(row["modified_at"] for row in rows)
        target.execute(
            "UPDATE dw.etl_watermark SET last_modified_at = %s, updated_at = CURRENT_TIMESTAMP "
            "WHERE source_name = 'sales'",
            (latest,),
        )
        target.commit()
        return len(rows)


if __name__ == "__main__":
    print(f"Linhas processadas: {run()}")
