# Power BI layer (future phase)

Power BI is the planned reporting layer for WD Dashboard. It is **not
implemented yet** -- no `.pbix` file exists in this repository, and no
Power BI connection is configured. This directory documents the intended
design so the model can be built directly against the dbt reporting marts
once Snowflake is populated.

- [`data_model.md`](data_model.md) -- the intended star schema: tables,
  keys, relationships, filter direction, and which Snowflake
  (dbt-built) tables Power BI should import.
- [`measures.md`](measures.md) -- starter DAX measures proposed for the
  semantic model.

## Planned source

Power BI would connect to Snowflake's `WD_ANALYTICS.ANALYTICS` and
`WD_ANALYTICS.REPORTING` schemas -- the dimension/fact tables and
pre-aggregated marts that dbt builds (see `dbt/wd_analytics/models/marts`).
It does not read `RAW` or `STAGING` directly, and it does not read the
sample CSVs.
