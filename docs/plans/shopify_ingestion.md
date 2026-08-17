# Shopify -> Snowflake RAW ingestion

The first real (non-sample) ingestion pipeline: pulls orders and products
from a store's Shopify Admin GraphQL API and loads them into the
already-existing `WD_ANALYTICS.RAW.SHOPIFY_ORDERS` /
`WD_ANALYTICS.RAW.SHOPIFY_PRODUCTS` tables (created by
`migrations/V1.0.0__init_wd_analytics.sql`, applied via
`schemachange deploy`; this pipeline never creates, alters, drops, or
truncates them).

## Flow

```text
Shopify GraphQL Admin API
        |
Python extracts JSON (cursor-paginated, ingestion/shopify/)
        |
Validate records (ingestion/validation/)
        |
Write temporary JSONL -- data/tmp/{ingestion_run_id}/
        |
PUT + COPY INTO the existing Snowflake RAW tables (ingestion/snowflake/)
```

Orchestrated by `ingestion/shopify_pipeline.py::run_shopify_ingestion`, run
independently per entity (orders, products) via
`scripts/run_shopify_ingestion.py`. Per entity:

```text
create run ID
    -> extract from Shopify (GraphQL, cursor-paginated, optional
       updated_at incremental filter)
    -> validate records
    -> write temporary JSONL
    -> verify JSONL line count
    -> verify Snowflake target contract (INFORMATION_SCHEMA.COLUMNS)
    -> PUT the JSONL onto the table's own stage
    -> COPY INTO the existing RAW table
    -> verify loaded row count
    -> clean up staged and local temporary files
```

A failure in one entity never stops the other. The pipeline as a whole is
only reported successful if every requested entity succeeded; on any
failure the local JSONL is kept (never the staged copy claims success),
no Snowflake success is claimed, and a concise error is printed with
enough context to retry or debug.

## Module map

| Module | Responsibility |
|---|---|
| `ingestion/shopify/client.py` | `ShopifyGraphQLClient` -- POSTs to the Admin API GraphQL endpoint, retries network errors and HTTP 429/5xx with exponential backoff, detects HTTP and GraphQL-level errors, inspects (but doesn't yet act on) cost/throttle extensions. |
| `ingestion/shopify/graphql_queries.py` | The four GraphQL query strings (orders, order line-item continuation, products, product variant continuation). |
| `ingestion/shopify/pagination.py` | Generic `hasNextPage`/`endCursor` walker shared by top-level and nested pagination. |
| `ingestion/shopify/orders.py`, `products.py` | Extraction + PII minimisation + safe nested-connection continuation (line items / variants). |
| `ingestion/validation/records.py` | Validates the JSONL envelope + payload before anything is written or loaded. |
| `ingestion/jsonl/writer.py` | Builds the metadata envelope and writes JSONL atomically (temp file + `os.replace`). |
| `ingestion/snowflake/loader.py` | Verifies the live table contract, then PUT + COPY INTO + row-count verification + stage cleanup. Never DDL. |
| `ingestion/snowflake/connection.py` | Thin context-manager wrapper around `ingestion.snowflake_client.connect` (added earlier for `scripts/test_snowflake_connection.py`) -- reused rather than duplicated. |
| `ingestion/shopify_pipeline.py` | Orchestrates the above per entity; not named `ingestion/pipeline.py` because that module is already the CSV sample pipeline's entry point. |

## Shopify custom-app requirements

Create a **custom app** in the store's Shopify Admin
(Settings -> Apps and sales channels -> Develop apps), not a public/OAuth
app -- this pipeline uses the app's `client_credentials` token exchange
(see `ingestion/shopify_client.py::fetch_access_token`, already exercised
by `scripts/test_shopify_connection.py`) purely as a way to obtain a
short-lived Admin API access token without storing a static token in
`.env`.

### Required Admin API access scopes

Read-only is sufficient -- this pipeline never writes to Shopify:

- `read_orders` (and `read_all_orders` if the app needs access to orders
  older than 60 days -- see **Limitations** below)
- `read_products`

## Environment variables

Set in `.env` (never committed -- see `.env.example` for the full
template):

| Variable | Used by | Notes |
|---|---|---|
| `SHOPIFY_CLIENT_ID`, `SHOPIFY_CLIENT_SECRET`, `SHOPIFY_TOKEN_URL` | `ingestion/shopify_client.py` | Custom-app credentials; reused to fetch the Admin API access token for GraphQL, not just REST. |
| `SHOPIFY_STORE_DOMAIN` | `ingestion/shopify/client.py` | e.g. `your-shop.myshopify.com`. |
| `SHOPIFY_API_VERSION` | `ingestion/shopify/client.py` | A stable, dated version (e.g. `2026-04`) -- `unstable` is rejected at config load. |
| `SHOPIFY_GRAPHQL_TIMEOUT_SECONDS`, `SHOPIFY_GRAPHQL_MAX_RETRIES`, `SHOPIFY_GRAPHQL_BACKOFF_BASE_SECONDS` | `ingestion/shopify/client.py` | Optional; all three default sensibly. |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA` | `ingestion/snowflake_client.py` | Same variables already used by `scripts/test_snowflake_connection.py`. |

## Running it

**First command to run -- extracts, validates, and writes JSONL, but
never touches Snowflake:**

```bash
python scripts/run_shopify_ingestion.py \
    --entities orders products \
    --updated-since 2026-08-01T00:00:00Z \
    --dry-run --keep-jsonl
```

Inspect the JSONL under `data/tmp/{ingestion_run_id}/` before ever
pointing this at Snowflake.

**Real Snowflake load**, once the dry run looks right and
`SNOWFLAKE_*` is set in `.env`:

```bash
python scripts/run_shopify_ingestion.py \
    --entities orders products \
    --updated-since 2026-08-01T00:00:00Z
```

This extracts, validates, writes JSONL, `PUT`s it to the target table's
own stage under a run-id-scoped path, `COPY INTO`s the existing RAW
table, verifies the row count, and removes the staged files -- then
deletes the local JSONL too, unless `--keep-jsonl` is given.

**Incremental extraction** -- only records Shopify has marked updated
after a given timestamp (a timezone-aware ISO-8601 string, validated by
the CLI before any network call):

```bash
python scripts/run_shopify_ingestion.py \
    --entities orders \
    --updated-since 2026-08-13T00:00:00Z
```

Omit `--updated-since` to resolve it from the persisted watermark
instead (see **Incremental watermark** below). A `--dry-run` (which never
opens a Snowflake connection to read one) or a first-ever run with no
stored watermark extracts everything the app can see, subject to the
order-history limitation below -- useful for products (no history limit)
but expensive for orders on a large, long-lived store.

**One entity only:**

```bash
python scripts/run_shopify_ingestion.py --entities products --updated-since 2026-08-01T00:00:00Z
```

## Temporary-file behaviour

JSONL is written to `data/tmp/{ingestion_run_id}/shopify_{entity}.jsonl`
(gitignored -- see `.gitignore`). Writes are atomic: built at a `.tmp`
sibling path, then moved into place with a single `os.replace`, so a
crash mid-write never leaves a partial file at the final name.

- **Dry run**: JSONL is always retained (there's nothing to have
  "succeeded" at loading).
- **Successful load**: JSONL is deleted, unless `--keep-jsonl` is given.
- **Any failure**: JSONL is always retained, for troubleshooting --
  regardless of `--keep-jsonl`.

## Idempotency

Each run gets a fresh `ingestion_run_id` (a UUID4 hex string). Snowflake
`COPY INTO` tracks per-table load history and, by default (this pipeline
never passes `FORCE=TRUE`), skips a file it has already loaded --
combined with a run-id-scoped stage path
(`@%SHOPIFY_ORDERS/{ingestion_run_id}/...`), retrying the *same* run with
the *same* `ingestion_run_id` cannot duplicate rows. There is
deliberately no manual `DELETE`/upsert logic: this module issues `PUT`,
`COPY INTO`, a read-only row-count `SELECT`, and `REMOVE` on the staged
copy -- nothing destructive, nothing that touches previously loaded rows.

The RAW layer intentionally retains multiple versions of the same
Shopify object across different `SOURCE_UPDATED_AT` values (overlapping
`--updated-since` windows are allowed) -- picking the latest version is a
dbt-layer concern, out of scope here.

## Security notes

- The Shopify access token is only ever sent in the
  `X-Shopify-Access-Token` header -- never in a URL, request body, log
  line, or exception message (see the retry-exhaustion and HTTP-error
  paths in `ingestion/shopify/client.py`, both built only from the
  response status/body).
- Order extraction requests `customer { id }` only -- no email, name,
  phone, or address is ever fetched, stored in JSONL, or loaded into
  Snowflake.
- Snowflake identifiers (database/schema/table names) come only from a
  fixed allowlist (`ingestion/snowflake/loader.py::ENTITY_TARGETS`),
  never from CLI input; the generated `ingestion_run_id` is regex-checked
  before it's spliced into a stage path (PUT/COPY INTO paths can't be
  bound parameters); the row-count verification query uses bound
  parameters.
- No `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, or other destructive/DDL SQL
  appears anywhere in this pipeline.

## Current limitations

- **Order history**: Shopify limits `orders` query results to the last
  60 days unless the custom app has been granted the
  `read_all_orders` scope. Without it, `--updated-since` values older
  than 60 days will silently return fewer orders than expected -- this
  is a Shopify API restriction, not a bug in this pipeline.
- ~~**No persisted watermark**~~ -- resolved, see **Incremental watermark**
  below.
- **No dbt deduplication**: RAW may contain multiple versions of the same
  object; picking the latest is future dbt work.
- **No customer entity**: customers are referenced by ID only (on
  orders), not extracted as their own entity.
- **No full historical Bulk Operations**: large one-time backfills should
  eventually use Shopify's Bulk Operations API instead of paginated
  GraphQL; out of scope for this phase.
- **Cost/throttle extension is inspected, not acted on**: the client logs
  Shopify's returned query cost/throttle status but doesn't yet
  proactively slow down based on it -- it relies on the 429 retry path
  instead.

## Airflow orchestration

`dags/wd_shopify_ingestion.py` schedules this pipeline daily as two
independent tasks, `extract_load_orders` and `extract_load_products` --
separate from `dags/wd_ecommerce_pipeline.py` (that DAG is scoped to the
local sample-CSV pipeline and has nothing to do with Shopify). No
dependency edge exists between the two tasks: a failure in one doesn't
block the other, matching this module's own per-entity failure
isolation. Each task calls `run_shopify_ingestion` directly (not via
subprocess), leaving `updated_since` unset so it resolves from the
persisted watermark (see **Incremental watermark** below) rather than
from any Airflow-scheduling state. Like `wd_ecommerce_pipeline.py`, the
DAG module imports cleanly with no Shopify/Snowflake credentials present
(the pipeline import happens inside each task callable, not at module
load time).

## Incremental watermark

`--updated-since`, when not supplied explicitly, is resolved from a
persisted per-`(entity, shop_domain)` watermark in
`WD_ANALYTICS.METADATA.INGESTION_WATERMARKS` (see
`ingestion/snowflake/watermark.py` and `docs/architecture.md`'s
"Snowflake schema ownership and evolution"). The watermark only advances
after a load actually succeeds, to the max `SOURCE_UPDATED_AT` among the
records that were loaded -- so a failed or skipped run never loses data:
the next successful run (whether the daily DAG or a manual CLI run)
picks up exactly where the last one left off. An explicit
`--updated-since` always overrides the stored watermark.
