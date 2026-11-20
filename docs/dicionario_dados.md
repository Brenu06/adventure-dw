# Dicionário resumido do Data Warehouse

## Granularidade

Cada registro de `dw.fact_sales` representa uma linha de
`Sales.SalesOrderDetail`. A chave natural é
`(sales_order_id, sales_order_detail_id)`.

## Dimensões

| Dimensão | Finalidade |
|---|---|
| `dim_date` | Permite análises por dia, mês, trimestre e ano. |
| `dim_product` | Descreve produto, categoria, subcategoria e preços. |
| `dim_customer` | Identifica o cliente e seu tipo: pessoa ou loja. |
| `dim_salesperson` | Identifica o vendedor associado ao pedido. |
| `dim_territory` | Permite análises por território e país. |

## Fato `fact_sales`

| Campo | Descrição |
|---|---|
| `order_qty` | Quantidade vendida na linha. |
| `unit_price` | Preço unitário. |
| `gross_amount` | Quantidade multiplicada pelo preço unitário. |
| `discount_amount` | Valor do desconto aplicado. |
| `net_amount` | Valor após o desconto. |
| `tax_amount` | Imposto informado no cabeçalho do pedido. |
| `freight_amount` | Frete informado no cabeçalho do pedido. |
| `total_due` | Total devido do pedido. |
| `modified_at` | Última alteração identificada na origem. |

## Controle incremental

`dw.etl_watermark` guarda o último `ModifiedDate` processado. A próxima
execução consulta somente registros posteriores a esse valor e usa `UPSERT`
para atualizar registros já existentes sem duplicá-los.

## Tabelas da stage

Os dados extraídos ficam temporariamente no schema `stage` antes de serem
carregados nas dimensões e na fato:

| Stage | Conteúdo |
|---|---|
| `stage.produto` | Dados alterados de produto. |
| `stage.cliente` | Dados alterados de cliente. |
| `stage.territorio` | Dados alterados de território. |
| `stage.vendedor` | Dados alterados de vendedor. |
| `stage.pedido` | Cabeçalho dos pedidos alterados. |
| `stage.item` | Linhas dos pedidos alteradas. |
