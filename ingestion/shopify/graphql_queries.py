"""GraphQL query strings for the Shopify Admin API.

Kept as plain module-level strings rather than a query-builder library --
these are the only four queries this pipeline needs, and a template
string is easier to read and diff than a generated one. Field selection
is deliberately minimal: analytics-relevant fields only, no customer PII
(see ingestion/shopify/orders.py and ingestion/shopify/products.py for
what gets dropped).
"""

from __future__ import annotations

ORDERS_QUERY = """
query Orders($first: Int!, $after: String, $query: String, $lineItemsFirst: Int!) {
  orders(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    pageInfo {
      hasNextPage
      endCursor
    }
    edges {
      node {
        id
        name
        createdAt
        updatedAt
        processedAt
        cancelledAt
        currencyCode
        displayFinancialStatus
        displayFulfillmentStatus
        customer {
          id
        }
        subtotalPriceSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        totalDiscountsSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        totalShippingPriceSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        totalTaxSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        totalPriceSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        lineItems(first: $lineItemsFirst) {
          pageInfo {
            hasNextPage
            endCursor
          }
          edges {
            node {
              id
              quantity
              sku
              product {
                id
              }
              variant {
                id
              }
              originalUnitPriceSet {
                shopMoney {
                  amount
                  currencyCode
                }
              }
              discountedTotalSet {
                shopMoney {
                  amount
                  currencyCode
                }
              }
            }
          }
        }
      }
    }
  }
}
"""

# Continuation query for a single order's line items, used only when the
# nested connection in ORDERS_QUERY reports hasNextPage: true -- see
# ingestion/shopify/orders.py::_fetch_remaining_line_items.
ORDER_LINE_ITEMS_PAGE_QUERY = """
query OrderLineItems($id: ID!, $first: Int!, $after: String) {
  order(id: $id) {
    id
    lineItems(first: $first, after: $after) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          id
          quantity
          sku
          product {
            id
          }
          variant {
            id
          }
          originalUnitPriceSet {
            shopMoney {
              amount
              currencyCode
            }
          }
          discountedTotalSet {
            shopMoney {
              amount
              currencyCode
            }
          }
        }
      }
    }
  }
}
"""

PRODUCTS_QUERY = """
query Products($first: Int!, $after: String, $query: String, $variantsFirst: Int!) {
  products(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    pageInfo {
      hasNextPage
      endCursor
    }
    edges {
      node {
        id
        title
        handle
        status
        vendor
        productType
        createdAt
        updatedAt
        tags
        variants(first: $variantsFirst) {
          pageInfo {
            hasNextPage
            endCursor
          }
          edges {
            node {
              id
              title
              sku
              price
              compareAtPrice
              inventoryQuantity
            }
          }
        }
      }
    }
  }
}
"""

# Continuation query for a single product's variants, used only when the
# nested connection in PRODUCTS_QUERY reports hasNextPage: true -- see
# ingestion/shopify/products.py::_fetch_remaining_variants.
PRODUCT_VARIANTS_PAGE_QUERY = """
query ProductVariants($id: ID!, $first: Int!, $after: String) {
  product(id: $id) {
    id
    variants(first: $first, after: $after) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          id
          title
          sku
          price
          compareAtPrice
          inventoryQuantity
        }
      }
    }
  }
}
"""
