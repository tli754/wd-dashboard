# Power BI data model (proposed)

Status: **design only**. Nothing in this document has been built in
Power BI yet -- there is no `.pbix` file in this repository. This is the
intended star schema for whoever builds the semantic model once
`WD_ANALYTICS.ANALYTICS`/`REPORTING` exist in Snowflake.

## Star schema

```text
   dim_date  ────────┐
                      │
dim_customers ────────┼──▶  fct_order_items
                      │
  dim_products ───────┘
```

One fact table, `fct_order_items`, at the centre; three dimensions, each
in a single one-to-many relationship with the fact table, filtering in a
single direction (dimension -> fact). No many-to-many or bidirectional
relationships are needed for this model.

## Fact table: `fct_order_items`

- **Grain**: one row per order line item (`order_item_id`). This matches
  the dbt fact model at
  `dbt/wd_analytics/models/marts/facts/fct_order_items.sql`.
- **Primary key**: `order_item_id`.
- **Foreign keys**: `date_key` -> `dim_date`, `customer_id` -> `dim_customers`,
  `product_id` -> `dim_products`.
- **Measures columns**: `quantity`, `unit_price`, `line_discount`,
  `line_total`, `unit_cost`, `line_cost`, `line_gross_profit`.
- **Other columns kept for filtering**: `order_id`, `order_status`,
  `order_date`.

## Dimension: `dim_date`

- **Grain**: one row per calendar day.
- **Primary key**: `date_key` (surrogate, `YYYYMMDD` integer).
- **Relationship**: `dim_date.date_key` (one) -> `fct_order_items.date_key` (many).
- **Filter direction**: single, dimension -> fact.
- Mark as the model's official Date table in Power BI (`Mark as date table`,
  using `date_day`) so time-intelligence DAX functions work.

## Dimension: `dim_customers`

- **Grain**: one row per customer.
- **Primary key**: `customer_id`.
- **Relationship**: `dim_customers.customer_id` (one) -> `fct_order_items.customer_id` (many).
- **Filter direction**: single, dimension -> fact.
- Attributes: `full_name`, `email`, `city`, `region`, `customer_since`.
- Returning-customer status is **not** a stored column here -- it is
  derived in `mart_customer_summary` and/or via DAX measures (see
  `measures.md`), so it always reflects the current filter context
  instead of a value frozen at dbt build time.

## Dimension: `dim_products`

- **Grain**: one row per product.
- **Primary key**: `product_id`.
- **Relationship**: `dim_products.product_id` (one) -> `fct_order_items.product_id` (many).
- **Filter direction**: single, dimension -> fact.
- Attributes: `sku`, `product_name`, `category`, `unit_price`, `unit_cost`,
  `unit_margin`.

## Tables to import from Snowflake

| Snowflake table (schema)                          | Role in Power BI          |
|-----------------------------------------------------|----------------------------|
| `WD_ANALYTICS.ANALYTICS.DIM_DATE`                   | Dimension                 |
| `WD_ANALYTICS.ANALYTICS.DIM_CUSTOMERS`              | Dimension                 |
| `WD_ANALYTICS.ANALYTICS.DIM_PRODUCTS`               | Dimension                 |
| `WD_ANALYTICS.ANALYTICS.FCT_ORDER_ITEMS`            | Fact                      |
| `WD_ANALYTICS.REPORTING.MART_DAILY_SALES`           | Optional: pre-aggregated visuals |
| `WD_ANALYTICS.REPORTING.MART_CUSTOMER_SUMMARY`      | Optional: customer-level visuals |
| `WD_ANALYTICS.REPORTING.MART_PRODUCT_PERFORMANCE`   | Optional: product-level visuals  |

The `REPORTING` marts are optional conveniences for visuals that only need
a pre-aggregated grain (e.g. a daily sales trend line); the star schema
above (`dim_date`/`dim_customers`/`dim_products`/`fct_order_items`) is
what the DAX measures in `measures.md` are written against, and is
sufficient on its own for every measure listed there.

Power BI should **not** import `RAW` or `STAGING` schema tables directly --
those are internal to the ingestion/dbt pipeline.
