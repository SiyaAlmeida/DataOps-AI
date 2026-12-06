# E-commerce Data Dictionary

## Source tables

| Dataset | Key | Relationships | Important fields |
|---|---|---|---|
| `customers` | `id` | — | `full_name`, unique `email`, optional `phone`, timestamps |
| `products` | `id` | — | unique `sku`, `name`, `category`, `price`, `cost`, `is_active` |
| `orders` | `id` | `customer_id` → customers | order `status`, subtotal/tax/shipping/total, `ordered_at` |
| `order_items` | `id` | `order_id` → orders; `product_id` → products | quantity, unit price, line total |
| `payments` | `id` | `order_id` → orders | amount, method, payment status, `paid_at` |
| `inventory` | `id` | `product_id` → products | warehouse, on-hand/reserved quantities, snapshot `updated_at` |
| `shipments` | `id` | `order_id` → orders | carrier, unique tracking number, status, shipment/delivery times |
| `returns` | `id` | `order_item_id` → order items | requested quantity/reason/status/refund and request time |

All source entities carry timestamps as defined by `infrastructure/postgres/001_initial_schema.sql`. Amounts use decimal types; source IDs are UUIDs.

## Bronze and Silver envelopes

Every Parquet row has a `record_json` string column containing a JSON envelope:

- Bronze: `_raw` is the decoded original connector record; `_metadata` contains dataset, source type, source locator, ingestion timestamp, batch ID, and optional source parse rejection reason.
- Silver: `_raw` contains normalized typed values; `_metadata` preserves source locator and batch ID plus transformation timestamp.
- Silver rejected datasets: `_raw` preserves original record values; `_metadata.rejection_reason` documents missing/invalid types, unknown fields, duplicate primary keys, or failed foreign-key checks.

Raw Bronze values are never standardized in place.

## Gold model

See [database_design.md](./database_design.md) for all table grains and keys. Key measures:

- `fact_orders.total_amount`: order total, counted exactly once per order.
- `fact_orders.item_count` / `quantity_total`: number of distinct order-item rows / sum of their quantities.
- `fact_payments.amount`: payment transaction amount, not sales revenue.
- `fact_inventory`: a source inventory snapshot; available quantity is on-hand minus reserved.
- `fact_returns.refund_amount`: return-record refund, not subtracted from gross sales automatically.
- Product item revenue is the sum of `order_items.line_total`.

## Metadata

- `dataops.ingestion_batches`: per source load, status, counts, watermarks and source context.
- `dataops.rejected_records`: source-ingestion rejections with payload, source locator and reason.
- `dataops.transformation_runs`: per transformation execution, layer, status, counts and errors.
- `dataops.transformation_batch_lineage`: association from ingestion batch to derived layer output path.
