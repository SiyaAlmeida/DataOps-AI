CREATE TABLE IF NOT EXISTS dataops.transformation_runs (
    id UUID PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    source_batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    source_layer VARCHAR(16) NOT NULL CHECK (source_layer IN ('bronze', 'silver', 'gold')),
    target_layer VARCHAR(16) NOT NULL CHECK (target_layer IN ('bronze', 'silver', 'gold')),
    transformation_name VARCHAR(160) NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    records_read BIGINT NOT NULL DEFAULT 0 CHECK (records_read >= 0),
    records_written BIGINT NOT NULL DEFAULT 0 CHECK (records_written >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    error_detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_transformation_runs_dataset_started
    ON dataops.transformation_runs (dataset_name, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_transformation_runs_source_batch
    ON dataops.transformation_runs (source_batch_id);

CREATE TABLE IF NOT EXISTS dataops.transformation_batch_lineage (
    id UUID PRIMARY KEY,
    transformation_run_id UUID NOT NULL REFERENCES dataops.transformation_runs(id) ON DELETE CASCADE,
    source_batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    dataset_name VARCHAR(160) NOT NULL,
    source_layer VARCHAR(16) NOT NULL,
    target_layer VARCHAR(16) NOT NULL,
    output_path TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (transformation_run_id, dataset_name, target_layer)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_customers (
    customer_id UUID PRIMARY KEY,
    full_name VARCHAR(200) NOT NULL,
    email VARCHAR(320) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.dim_products (
    product_id UUID PRIMARY KEY,
    sku VARCHAR(64) NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    category VARCHAR(100) NOT NULL,
    price NUMERIC(12,2) NOT NULL,
    cost NUMERIC(12,2) NOT NULL,
    is_active BOOLEAN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key INTEGER PRIMARY KEY,
    calendar_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(16) NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.fact_orders (
    order_id UUID PRIMARY KEY,
    customer_id UUID NOT NULL REFERENCES warehouse.dim_customers(customer_id),
    order_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    status VARCHAR(32) NOT NULL,
    subtotal NUMERIC(12,2) NOT NULL,
    tax_amount NUMERIC(12,2) NOT NULL,
    shipping_amount NUMERIC(12,2) NOT NULL,
    total_amount NUMERIC(12,2) NOT NULL,
    item_count INTEGER NOT NULL,
    quantity_total INTEGER NOT NULL,
    ordered_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fact_orders_date_customer
    ON warehouse.fact_orders (order_date_key, customer_id);
CREATE TABLE IF NOT EXISTS warehouse.fact_payments (
    payment_id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES warehouse.fact_orders(order_id),
    status VARCHAR(32) NOT NULL,
    method VARCHAR(32) NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    paid_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS warehouse.fact_inventory (
    inventory_id UUID PRIMARY KEY,
    product_id UUID NOT NULL REFERENCES warehouse.dim_products(product_id),
    snapshot_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    warehouse_code VARCHAR(64) NOT NULL,
    quantity_on_hand INTEGER NOT NULL,
    quantity_reserved INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.fact_shipments (
    shipment_id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES warehouse.fact_orders(order_id),
    status VARCHAR(32) NOT NULL,
    carrier VARCHAR(100) NOT NULL,
    shipped_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS warehouse.fact_returns (
    return_id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES warehouse.fact_orders(order_id),
    product_id UUID NOT NULL REFERENCES warehouse.dim_products(product_id),
    requested_date_key INTEGER NOT NULL REFERENCES warehouse.dim_date(date_key),
    status VARCHAR(32) NOT NULL,
    quantity INTEGER NOT NULL,
    refund_amount NUMERIC(12,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.mart_daily_sales (
    sales_date DATE PRIMARY KEY,
    order_count BIGINT NOT NULL,
    item_quantity BIGINT NOT NULL,
    subtotal NUMERIC(14,2) NOT NULL,
    tax_amount NUMERIC(14,2) NOT NULL,
    shipping_amount NUMERIC(14,2) NOT NULL,
    gross_revenue NUMERIC(14,2) NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.mart_monthly_revenue (
    month_start DATE PRIMARY KEY,
    order_count BIGINT NOT NULL,
    gross_revenue NUMERIC(14,2) NOT NULL,
    average_order_value NUMERIC(14,2) NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.mart_product_performance (
    product_id UUID PRIMARY KEY REFERENCES warehouse.dim_products(product_id),
    units_sold BIGINT NOT NULL,
    order_count BIGINT NOT NULL,
    item_revenue NUMERIC(14,2) NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.mart_customer_purchasing (
    customer_id UUID PRIMARY KEY REFERENCES warehouse.dim_customers(customer_id),
    order_count BIGINT NOT NULL,
    lifetime_revenue NUMERIC(14,2) NOT NULL,
    average_order_value NUMERIC(14,2) NOT NULL,
    first_order_at TIMESTAMPTZ,
    last_order_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS warehouse.mart_payment_status (
    status VARCHAR(32) PRIMARY KEY,
    payment_count BIGINT NOT NULL,
    amount NUMERIC(14,2) NOT NULL
);
CREATE TABLE IF NOT EXISTS warehouse.mart_inventory_summary (
    product_id UUID NOT NULL REFERENCES warehouse.dim_products(product_id),
    warehouse_code VARCHAR(64) NOT NULL,
    quantity_on_hand BIGINT NOT NULL,
    quantity_reserved BIGINT NOT NULL,
    available_quantity BIGINT NOT NULL,
    PRIMARY KEY (product_id, warehouse_code)
);
CREATE TABLE IF NOT EXISTS warehouse.mart_return_analysis (
    status VARCHAR(32) PRIMARY KEY,
    return_count BIGINT NOT NULL,
    returned_quantity BIGINT NOT NULL,
    refund_amount NUMERIC(14,2) NOT NULL
);
