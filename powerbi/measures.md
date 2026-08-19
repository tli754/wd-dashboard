# Power BI starter measures (proposed)

Status: **proposed DAX only, and currently blocked**. These have not been
created in a `.pbix` file, and beyond that every measure below reads
from `fct_order_items` and/or `dim_customers` -- neither exists in the
dbt project right now. The project is scoped down to products/orders
only (see `docs/architecture.md`'s "Current phase" and `data_model.md`'s
status note): there's no `customers` or `order_items` RAW table yet, so
none of these measures can be built today, even once a `.pbix` file
exists. They're kept here as the target measure set for once the fact
table and customer dimension come back, not a finished measure library.

All revenue/profit/order-count measures are scoped to `order_status =
"completed"`, matching the same convention used by the dbt reporting
marts before they were removed (`mart_daily_sales`, `mart_customer_summary`,
`mart_product_performance`) -- refunded and cancelled orders are excluded
so the numbers agree between dbt and Power BI once both sides exist again.

```dax
Total Revenue =
CALCULATE (
    SUM ( fct_order_items[line_total] ),
    fct_order_items[order_status] = "completed"
)
```

```dax
Total Orders =
CALCULATE (
    DISTINCTCOUNT ( fct_order_items[order_id] ),
    fct_order_items[order_status] = "completed"
)
```

```dax
Units Sold =
CALCULATE (
    SUM ( fct_order_items[quantity] ),
    fct_order_items[order_status] = "completed"
)
```

```dax
Average Order Value =
DIVIDE ( [Total Revenue], [Total Orders] )
```

```dax
Gross Profit =
CALCULATE (
    SUM ( fct_order_items[line_gross_profit] ),
    fct_order_items[order_status] = "completed"
)
```

```dax
Gross Margin Percentage =
DIVIDE ( [Gross Profit], [Total Revenue] )
```

```dax
Customer Count =
DISTINCTCOUNT ( dim_customers[customer_id] )
```

```dax
Returning Customer Count =
CALCULATE (
    DISTINCTCOUNT ( fct_order_items[customer_id] ),
    FILTER (
        VALUES ( fct_order_items[customer_id] ),
        CALCULATE (
            DISTINCTCOUNT ( fct_order_items[order_id] ),
            fct_order_items[order_status] = "completed"
        ) > 1
    )
)
```

```dax
Returning Customer Rate =
DIVIDE ( [Returning Customer Count], [Customer Count] )
```

## Notes

- `Returning Customer Count`/`Rate` intentionally derive "returning" from
  completed order count at query time (> 1 completed order), rather than
  from a stored flag, so it responds correctly to date/region/category
  filters. This mirrored `is_returning_customer` in
  `mart_customer_summary.sql`, which used the same > 1 rule for the
  whole-history case, before that mart was removed in the
  products/orders-only scope-down -- restore both together.
- `Customer Count` is intentionally *not* filtered to completed orders --
  it counts every customer in `dim_customers`, matching how a
  denominator for a rate should behave. Adjust if a different definition
  (e.g. "customers with any order") is wanted later.
