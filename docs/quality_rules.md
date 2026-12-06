# Quality Rule Reference

## Configuration contract

Rules live in `data_quality/configurations/rules.yml`; the engine can load an alternate file using `QUALITY_RULES_FILE`. A dataset entry contains `rules`. Each rule supports:

```yaml
- id: customers.email.format
  name: Customer email format
  type: email
  column: email
  severity: high
  warning_threshold_pct: 0
  failure_threshold_pct: 0
  layers: [source, bronze, silver]
  enabled: true
```

`layers`, `enabled`, and explicit thresholds are optional. Severity must be one of `critical`, `high`, `medium`, `low`. The default threshold for row-level rules is zero, so any violation is recorded as failed; configure warning/failure percentages to allow a tolerance. The `failure_percentage` is the number of failing records divided by records evaluated. For uniqueness, the failed record count is the number of duplicate rows beyond the retained first row, not the number of duplicate groups.

Supported rule types:

| Type | Parameters / behavior |
|---|---|
| `not_null` | `column`; counts missing/null/empty values |
| `unique` | `column` or composite `columns`; counts duplicate rows after the first key occurrence |
| `email`, `phone` | `column`; phone digit bounds may be configured |
| `nonnegative`, `positive` | `column`; numeric range |
| `accepted_values` | `column`, configured `values` |
| `timestamp_order` | `earlier`, `later`; `require_both: false` permits a null pair |
| `conditional_required` | `column` required when `when_column` equals `when_value` |
| `foreign_key` | `column`, `reference_dataset`, optional `reference_column` (default `id`) |
| `timestamp_consistency` | Compare row/parent timestamps using configured relation key and columns |
| `order_components` | `total_amount == subtotal + tax_amount + shipping_amount`, cent tolerance |
| `order_pricing` | Generator-defined tax rate and shipping threshold/fee |
| `order_items_subtotal` | One order's subtotal vs. sum of related item line totals |
| `order_item_total` | `line_total == quantity * unit_price` |
| `inventory_capacity` | Reserved quantity cannot exceed on-hand quantity |
| `payment_date` | Require `paid_at` for configured payment statuses |
| `return_consistency` | Return quantity/refund amount versus its order-item record |

Observability emits equivalent persisted result entries for `freshness`, `volume_change`, and `schema_change`. Spark rejection counts and dbt test artifacts are imported as result entries rather than re-running their checks.

## Current e-commerce coverage

`customers`: ID/email required and unique, email and optional phone validity, created/updated ordering.

`products`: ID/SKU required and unique, nonnegative price/cost, created/updated ordering.

`orders`: required/unique ID, allowed statuses, existing customer, nonnegative total, total-component reconciliation, generator-specific tax/shipping calculation, subtotal-vs-item reconciliation, and timestamp ordering.

`order_items`: required/unique ID and `(order_id, product_id)` business key, existing order/product, positive quantity, line-total reconciliation.

`payments`: unique ID, existing order, nonnegative amount, allowed status, and a `paid_at` timestamp for captured/refunded statuses. No payment sum-vs-order assertion is made because the source schema allows multiple attempts and does not specify settlement rules.

`inventory`: unique `(product_id, warehouse_code)`, existing product, nonnegative quantities, and reserved quantity not above on-hand.

`shipments`: unique ID, existing order, allowed status, delivery-after-shipping ordering, delivered timestamp requirement, and shipment-after-order consistency.

`returns`: unique ID, existing order item, allowed status, positive quantity, nonnegative refund, request-after-item timestamp, returned quantity not above ordered quantity, and generator-consistent refund calculation.

For Silver/Gold outcomes, existing rejections remain available in the rejected-record store. Quality issue history is not a replacement quarantine.
