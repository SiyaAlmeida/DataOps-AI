SELECT format(
    'CREATE ROLE %I WITH LOGIN REPLICATION PASSWORD %L',
    :'cdc_user',
    :'cdc_password'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'cdc_user')
\gexec

ALTER ROLE :"cdc_user" WITH LOGIN REPLICATION PASSWORD :'cdc_password';
GRANT USAGE ON SCHEMA source TO :"cdc_user";
GRANT SELECT ON ALL TABLES IN SCHEMA source TO :"cdc_user";
ALTER DEFAULT PRIVILEGES IN SCHEMA source
    GRANT SELECT ON TABLES TO :"cdc_user";

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'dataops_publication'
    ) THEN
        CREATE PUBLICATION dataops_publication FOR TABLE
            source.customers,
            source.products,
            source.orders,
            source.order_items,
            source.payments,
            source.inventory,
            source.shipments,
            source.returns;
    END IF;
END
$$;
