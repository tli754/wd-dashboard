# Data dictionary

Source: `data/sample/*.csv`. These are the same columns validated by
`ingestion/config.py:REQUIRED_COLUMNS`. Not loaded into Snowflake yet --
`load_snowflake_raw` in `dags/wd_ecommerce_pipeline.py` is still a
placeholder, and no RAW table exists for this CSV data until a
migration under `migrations/` adds one (see `docs/architecture.md`).

## customers.csv

| Column | Type | Description |
|---|---|---|
| `customer_id` | string | Primary key. |
| `first_name` | string | |
| `last_name` | string | |
| `email` | string | |
| `city` | string | NZ city. |
| `region` | string | NZ region. |
| `created_at` | date (`YYYY-MM-DD`) | Account creation date. |

## products.csv

| Column | Type | Description |
|---|---|---|
| `product_id` | string | Primary key. |
| `sku` | string | Stock-keeping unit code. |
| `product_name` | string | |
| `category` | string | One of: Outerwear, Footwear, Camping, Accessories, Homeware. |
| `unit_cost` | decimal (NZD) | Cost to the business per unit. Non-negative. |
| `unit_price` | decimal (NZD) | List price per unit. Non-negative. |
| `created_at` | date (`YYYY-MM-DD`) | Date the product was added to the catalogue. |

## orders.csv

| Column | Type | Description |
|---|---|---|
| `order_id` | string | Primary key. |
| `customer_id` | string | Foreign key to `customers.customer_id`. |
| `order_date` | date (`YYYY-MM-DD`) | |
| `order_status` | string | One of: `completed`, `refunded`, `cancelled`. |
| `shipping_amount` | decimal (NZD) | Non-negative. |
| `discount_amount` | decimal (NZD) | Order-level discount. Non-negative. |
| `order_total` | decimal (NZD) | Must equal `sum(order_items.line_total) + shipping_amount - discount_amount` for the order, within $0.01. |

## order_items.csv

| Column | Type | Description |
|---|---|---|
| `order_item_id` | string | Primary key. |
| `order_id` | string | Foreign key to `orders.order_id`. |
| `product_id` | string | Foreign key to `products.product_id`. |
| `quantity` | integer | Non-negative. |
| `unit_price` | decimal (NZD) | Non-negative; price at time of sale. |
| `line_discount` | decimal (NZD) | Non-negative. |
| `line_total` | decimal (NZD) | Must equal `quantity * unit_price - line_discount`. |

## Relationships

```text
customers (1) ──< orders (many)
orders (1) ──< order_items (many)
products (1) ──< order_items (many)
```

## Sample data characteristics

- 20 customers, 15 products, 40 orders, 60 order items.
- Order dates span 2026-02-04 to 2026-08-10 (>3 months).
- 8 of the 20 customers have more than one order (returning customers);
  the rest have exactly one.
- All three order statuses are represented (`completed`, `refunded`,
  `cancelled`).
- All monetary values are NZD.
- Data is entirely fictional; no real customer information is used.
