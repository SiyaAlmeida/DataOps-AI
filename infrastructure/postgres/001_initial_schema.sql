CREATE SCHEMA IF NOT EXISTS source;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS dataops;

CREATE TABLE IF NOT EXISTS source.customers (
    id UUID PRIMARY KEY,
    full_name VARCHAR(200) NOT NULL,
    email VARCHAR(320) NOT NULL UNIQUE,
    phone VARCHAR(40),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_customers_created_at ON source.customers (created_at);

CREATE TABLE IF NOT EXISTS source.products (
    id UUID PRIMARY KEY,
    sku VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(200) NOT NULL,
    category VARCHAR(100) NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    cost NUMERIC(12, 2) NOT NULL CHECK (cost >= 0),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_products_category ON source.products (category);

CREATE TABLE IF NOT EXISTS source.orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL REFERENCES source.customers(id) ON DELETE RESTRICT,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'processing', 'shipped', 'delivered', 'cancelled')),
    subtotal NUMERIC(12, 2) NOT NULL CHECK (subtotal >= 0),
    tax_amount NUMERIC(12, 2) NOT NULL CHECK (tax_amount >= 0),
    shipping_amount NUMERIC(12, 2) NOT NULL CHECK (shipping_amount >= 0),
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    ordered_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_orders_customer_id ON source.orders (customer_id);
CREATE INDEX IF NOT EXISTS ix_orders_ordered_at ON source.orders (ordered_at);
CREATE INDEX IF NOT EXISTS ix_orders_status ON source.orders (status);

CREATE TABLE IF NOT EXISTS source.order_items (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES source.orders(id) ON DELETE CASCADE,
    product_id UUID NOT NULL REFERENCES source.products(id) ON DELETE RESTRICT,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    line_total NUMERIC(12, 2) NOT NULL CHECK (line_total >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, product_id)
);
CREATE INDEX IF NOT EXISTS ix_order_items_product_id ON source.order_items (product_id);

CREATE TABLE IF NOT EXISTS source.payments (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES source.orders(id) ON DELETE CASCADE,
    amount NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    method VARCHAR(32) NOT NULL CHECK (method IN ('credit_card', 'debit_card', 'paypal', 'gift_card')),
    status VARCHAR(32) NOT NULL CHECK (status IN ('authorized', 'captured', 'failed', 'refunded')),
    paid_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_payments_order_id ON source.payments (order_id);

CREATE TABLE IF NOT EXISTS source.inventory (
    id UUID PRIMARY KEY,
    product_id UUID NOT NULL REFERENCES source.products(id) ON DELETE CASCADE,
    warehouse_code VARCHAR(64) NOT NULL,
    quantity_on_hand INTEGER NOT NULL CHECK (quantity_on_hand >= 0),
    quantity_reserved INTEGER NOT NULL CHECK (quantity_reserved >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (quantity_reserved <= quantity_on_hand),
    UNIQUE (product_id, warehouse_code)
);
CREATE INDEX IF NOT EXISTS ix_inventory_warehouse_code ON source.inventory (warehouse_code);

CREATE TABLE IF NOT EXISTS source.shipments (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES source.orders(id) ON DELETE CASCADE,
    carrier VARCHAR(100) NOT NULL,
    tracking_number VARCHAR(100) NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL CHECK (status IN ('label_created', 'in_transit', 'delivered', 'exception')),
    shipped_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (delivered_at IS NULL OR shipped_at IS NULL OR delivered_at >= shipped_at)
);
CREATE INDEX IF NOT EXISTS ix_shipments_order_id ON source.shipments (order_id);

CREATE TABLE IF NOT EXISTS source.returns (
    id UUID PRIMARY KEY,
    order_item_id UUID NOT NULL REFERENCES source.order_items(id) ON DELETE RESTRICT,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    reason VARCHAR(200) NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('requested', 'approved', 'rejected', 'received', 'refunded')),
    refund_amount NUMERIC(12, 2) NOT NULL CHECK (refund_amount >= 0),
    requested_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_returns_order_item_id ON source.returns (order_item_id);

CREATE TABLE IF NOT EXISTS dataops.data_sources (
    id UUID PRIMARY KEY,
    name VARCHAR(160) NOT NULL UNIQUE,
    source_type VARCHAR(64) NOT NULL,
    connection_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dataops.datasets (
    id UUID PRIMARY KEY,
    data_source_id UUID REFERENCES dataops.data_sources(id) ON DELETE SET NULL,
    name VARCHAR(160) NOT NULL,
    schema_name VARCHAR(160) NOT NULL,
    table_name VARCHAR(160) NOT NULL,
    description TEXT,
    expected_schema JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_name, table_name)
);
CREATE INDEX IF NOT EXISTS ix_datasets_data_source_id ON dataops.datasets (data_source_id);

CREATE TABLE IF NOT EXISTS dataops.pipelines (
    id UUID PRIMARY KEY,
    name VARCHAR(160) NOT NULL UNIQUE,
    description TEXT,
    configuration JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dataops.pipeline_runs (
    id UUID PRIMARY KEY,
    pipeline_id UUID NOT NULL REFERENCES dataops.pipelines(id) ON DELETE RESTRICT,
    status VARCHAR(32) NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    rows_read BIGINT NOT NULL DEFAULT 0 CHECK (rows_read >= 0),
    rows_written BIGINT NOT NULL DEFAULT 0 CHECK (rows_written >= 0),
    error_message TEXT,
    run_context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (finished_at IS NULL OR started_at IS NULL OR finished_at >= started_at)
);
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_pipeline_started ON dataops.pipeline_runs (pipeline_id, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_status ON dataops.pipeline_runs (status);

CREATE TABLE IF NOT EXISTS dataops.ingestion_batches (
    id UUID PRIMARY KEY,
    data_source_id UUID REFERENCES dataops.data_sources(id) ON DELETE SET NULL,
    dataset_id UUID REFERENCES dataops.datasets(id) ON DELETE SET NULL,
    pipeline_run_id UUID REFERENCES dataops.pipeline_runs(id) ON DELETE SET NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'partial')),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    records_received BIGINT NOT NULL DEFAULT 0 CHECK (records_received >= 0),
    records_loaded BIGINT NOT NULL DEFAULT 0 CHECK (records_loaded >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    batch_context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_ingestion_batches_dataset_created ON dataops.ingestion_batches (dataset_id, created_at DESC);

CREATE TABLE IF NOT EXISTS dataops.ingestion_watermarks (
    id UUID PRIMARY KEY,
    dataset_id UUID NOT NULL REFERENCES dataops.datasets(id) ON DELETE CASCADE,
    watermark_key VARCHAR(160) NOT NULL DEFAULT 'updated_at',
    watermark_value TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, watermark_key)
);

CREATE TABLE IF NOT EXISTS dataops.rejected_records (
    id UUID PRIMARY KEY,
    ingestion_batch_id UUID NOT NULL REFERENCES dataops.ingestion_batches(id) ON DELETE CASCADE,
    dataset_id UUID REFERENCES dataops.datasets(id) ON DELETE SET NULL,
    record_key VARCHAR(256),
    payload JSONB NOT NULL,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rejected_records_batch_id ON dataops.rejected_records (ingestion_batch_id);
CREATE INDEX IF NOT EXISTS ix_rejected_records_dataset_time ON dataops.rejected_records (dataset_id, rejected_at DESC);
