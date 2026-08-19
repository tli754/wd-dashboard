# Power BI data model (proposed)

Status: **design only, and currently blocked**. Nothing in this document
has been built in Power BI yet -- there is no `.pbix` file in this
repository. Beyond that, the dbt project is presently scoped down to
**products/orders only** (see `docs/architecture.md`'s "Current phase"):
there's no `customers` or `order_items` RAW table yet, so `dbt/models/`
has no `fct_order_items` or `dim_customers`, and none of the reporting
marts. Only `dim_date` and `dim_products` exist today, and neither has
a fact table to join to.

The star schema below is the **target** design for whoever builds the
semantic model once the fact table and customer dimension come back
(alongside `WD_ANALYTICS.ANALYTICS`/`REPORTING` existing in Snowflake)
-- it is not buildable against what's in `dbt/models/` right now.

## Star schema (target, not yet buildable)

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

## Fact table: `fct_order_items` (not currently built)

- **Grain**: one row per order line item (`order_item_id`). This matched
  the dbt fact model that used to live at
  `dbt/models/marts/facts/fct_order_items.sql`, removed when the
  project scoped down to products/orders only -- restore it (and
  `stg_order_items`) when `order_items` RAW data exists again.
- **Primary key**: `order_item_id`.
- **Foreign keys**: `date_key` -> `dim_date`, `customer_id` -> `dim_customers`,
  `product_id` -> `dim_products`.
- **Measures columns**: `quantity`, `unit_price`, `line_discount`,
  `line_total`, `unit_cost`, `line_cost`, `line_gross_profit`.
- **Other columns kept for filtering**: `order_id`, `order_status`,
  `order_date`.

## Dimension: `dim_date` (exists today, currently unattached)

- **Grain**: one row per calendar day.
- **Primary key**: `date_key` (surrogate, `YYYYMMDD` integer).
- **Relationship (target)**: `dim_date.date_key` (one) -> `fct_order_items.date_key` (many)
  -- inert until the fact table exists.
- **Filter direction**: single, dimension -> fact.
- Mark as the model's official Date table in Power BI (`Mark as date table`,
  using `date_day`) so time-intelligence DAX functions work.

## Dimension: `dim_customers` (not currently built)

- **Grain**: one row per customer.
- **Primary key**: `customer_id`.
- **Relationship (target)**: `dim_customers.customer_id` (one) -> `fct_order_items.customer_id` (many).
- **Filter direction**: single, dimension -> fact.
- Attributes: `full_name`, `email`, `city`, `region`, `customer_since`.
- Returning-customer status was **not** a stored column here -- it was
  derived in `mart_customer_summary` and/or via DAX measures (see
  `measures.md`), so it always reflects the current filter context
  instead of a value frozen at dbt build time. Restore alongside
  `stg_customers` when `customers` RAW data exists again.

## Dimension: `dim_products` (exists today, currently unattached)

- **Grain**: one row per product.
- **Primary key**: `product_id`.
- **Relationship (target)**: `dim_products.product_id` (one) -> `fct_order_items.product_id` (many)
  -- inert until the fact table exists.
- **Filter direction**: single, dimension -> fact.
- Attributes: `sku`, `product_name`, `category`, `unit_price`, `unit_cost`,
  `unit_margin`.

## Tables to import from Snowflake

| Snowflake table (schema)                          | Role in Power BI          | Exists today? |
|-----------------------------------------------------|----------------------------|----|
| `WD_ANALYTICS.ANALYTICS.DIM_DATE`                   | Dimension                 | Yes, but no fact to join to |
| `WD_ANALYTICS.ANALYTICS.DIM_PRODUCTS`               | Dimension                 | Yes, but no fact to join to |
| `WD_ANALYTICS.ANALYTICS.DIM_CUSTOMERS`              | Dimension                 | No -- needs `customers` RAW + `stg_customers` |
| `WD_ANALYTICS.ANALYTICS.FCT_ORDER_ITEMS`            | Fact                      | No -- needs `order_items` RAW + `stg_order_items` |
| `WD_ANALYTICS.REPORTING.MART_DAILY_SALES`           | Optional: pre-aggregated visuals | No -- built from `fct_order_items` |
| `WD_ANALYTICS.REPORTING.MART_CUSTOMER_SUMMARY`      | Optional: customer-level visuals | No -- built from `fct_order_items`/`dim_customers` |
| `WD_ANALYTICS.REPORTING.MART_PRODUCT_PERFORMANCE`   | Optional: product-level visuals  | No -- built from `fct_order_items` |

There is nothing meaningful to import into Power BI yet: `dim_date` and
`dim_products` alone don't support any measure in `measures.md` --
every one of them reads from `fct_order_items` or `dim_customers`. Once
those come back, the `REPORTING` marts remain optional conveniences for
visuals that only need a pre-aggregated grain; the star schema above is
what `measures.md` is written against and is sufficient on its own.

Power BI should **not** import `RAW` or `STAGING` schema tables directly --
those are internal to the ingestion/dbt pipeline.
