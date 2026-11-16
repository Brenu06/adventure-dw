CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.etl_watermark (
    source_name text PRIMARY KEY,
    last_modified_at timestamp NOT NULL DEFAULT '1900-01-01',
    updated_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key integer PRIMARY KEY,
    full_date date NOT NULL UNIQUE,
    year smallint NOT NULL,
    quarter smallint NOT NULL,
    month smallint NOT NULL,
    month_name text NOT NULL,
    day smallint NOT NULL,
    day_of_week smallint NOT NULL,
    day_name text NOT NULL,
    is_weekend boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id integer NOT NULL UNIQUE,
    product_name text NOT NULL,
    product_number text,
    color text,
    product_subcategory text,
    product_category text,
    standard_cost numeric(19,4),
    list_price numeric(19,4),
    size text,
    weight numeric(19,4),
    is_active boolean NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id integer NOT NULL UNIQUE,
    customer_name text,
    customer_type text NOT NULL,
    territory_name text
);

CREATE TABLE IF NOT EXISTS dw.dim_salesperson (
    salesperson_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    salesperson_id integer NOT NULL UNIQUE,
    salesperson_name text NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_territory (
    territory_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    territory_id integer NOT NULL UNIQUE,
    territory_name text NOT NULL,
    country_region text,
    territory_group text
);

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sales_order_id integer NOT NULL,
    sales_order_detail_id integer NOT NULL,
    order_date_key integer NOT NULL REFERENCES dw.dim_date(date_key),
    product_key bigint NOT NULL REFERENCES dw.dim_product(product_key),
    customer_key bigint NOT NULL REFERENCES dw.dim_customer(customer_key),
    salesperson_key bigint REFERENCES dw.dim_salesperson(salesperson_key),
    territory_key bigint REFERENCES dw.dim_territory(territory_key),
    order_qty integer NOT NULL,
    unit_price numeric(19,4) NOT NULL,
    unit_price_discount numeric(19,4) NOT NULL,
    gross_amount numeric(19,4) NOT NULL,
    discount_amount numeric(19,4) NOT NULL,
    net_amount numeric(19,4) NOT NULL,
    tax_amount numeric(19,4) NOT NULL,
    freight_amount numeric(19,4) NOT NULL,
    total_due numeric(19,4) NOT NULL,
    modified_at timestamp NOT NULL,
    UNIQUE (sales_order_id, sales_order_detail_id)
);

CREATE INDEX IF NOT EXISTS ix_fact_sales_order_date ON dw.fact_sales(order_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_product ON dw.fact_sales(product_key);
CREATE INDEX IF NOT EXISTS ix_fact_sales_customer ON dw.fact_sales(customer_key);
