CREATE SCHEMA IF NOT EXISTS stage;

CREATE TABLE IF NOT EXISTS stage.etl_watermark (
    source_name text PRIMARY KEY,
    last_modified_at timestamp NOT NULL DEFAULT '1900-01-01',
    updated_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stage.produto (
    product_id integer PRIMARY KEY,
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

CREATE TABLE IF NOT EXISTS stage.cliente (
    customer_id integer PRIMARY KEY,
    customer_name text,
    customer_type text NOT NULL,
    territory_name text
);

CREATE TABLE IF NOT EXISTS stage.territorio (
    territory_id integer PRIMARY KEY,
    territory_name text NOT NULL,
    country_region text,
    territory_group text
);

CREATE TABLE IF NOT EXISTS stage.vendedor (
    salesperson_id integer PRIMARY KEY,
    salesperson_name text NOT NULL
);

CREATE TABLE IF NOT EXISTS stage.pedido (
    sales_order_id integer PRIMARY KEY,
    order_date date NOT NULL,
    customer_id integer,
    territory_id integer,
    salesperson_id integer,
    tax_amount numeric(19,4) NOT NULL,
    freight_amount numeric(19,4) NOT NULL,
    total_due numeric(19,4) NOT NULL,
    modified_at timestamp NOT NULL
);

CREATE TABLE IF NOT EXISTS stage.item (
    sales_order_id integer NOT NULL,
    sales_order_detail_id integer NOT NULL,
    product_id integer NOT NULL,
    order_qty integer NOT NULL,
    unit_price numeric(19,4) NOT NULL,
    unit_price_discount numeric(19,4) NOT NULL,
    modified_at timestamp NOT NULL,
    PRIMARY KEY (sales_order_id, sales_order_detail_id)
);
