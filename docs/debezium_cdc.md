# Debezium PostgreSQL CDC

## PostgreSQL replication setup

The Compose PostgreSQL service starts with `wal_level=logical`, ten replication senders, and ten replication slots. After migration `007_kafka_cdc.sql` creates the CDC metadata and Silver overlay tables, the `cdc-db-init` one-shot service runs [`init_cdc.sql`](../infrastructure/kafka/init_cdc.sql) as the configured PostgreSQL administrator. It creates/updates a dedicated login with `REPLICATION`, grants `USAGE` and `SELECT` on `source`, and creates the fixed `dataops_publication` for the eight e-commerce tables. The Debezium connector does not use the application superuser.

The reusable connector definition is [`postgres-connector.json`](../infrastructure/kafka/postgres-connector.json). Credentials are resolved on the Connect worker from environment variables by Kafka Connect's `EnvVarConfigProvider`; the checked-in JSON contains no passwords. The connector uses the `pgoutput` logical decoding plugin, one persistent slot (`dataops_cdc`), the pre-created publication, an initial snapshot, JSON converters with schemas disabled, and a table include list restricted to `source.customers`, `source.products`, `source.orders`, `source.order_items`, `source.payments`, `source.inventory`, `source.shipments`, and `source.returns`. Deletes emit a Debezium delete record and Kafka tombstone. The slot is not dropped on shutdown so Connect can resume.

Register or check the connector manually:

```powershell
$env:DEBEZIUM_CONNECT_URL = "http://localhost:8083"
python -m streaming.debezium.connector_config --wait-seconds 120
python -m streaming.debezium.connector_config --status
Invoke-RestMethod -Uri http://localhost:8083/connectors/dataops-postgres-source/status
```

The Compose bootstrap automatically ensures the topics and registers/upserts the connector before starting the consumer. Kafka Connect's `RUNNING` state is a health signal, not proof that the connector has emitted and persisted a particular row.

## Event envelope

The parser accepts both JSON Converter shapes (envelope at the root or under `payload`), and handles optional `before`, `after`, `source`, and timestamp fields. Debezium operation codes map to `insert` (`c`), `update` (`u`), `delete` (`d`), and `snapshot` (`r`). A null Kafka value with a key is represented as a `tombstone`. Event identity is SHA-256 of `(topic, partition, offset)`. Source table, database/schema metadata, primary key, source LSN, before/after state, original parsed event, event timestamp, and Kafka coordinates are retained.

Malformed payloads do not get silently skipped: the consumer writes a malformed envelope to the CDC Bronze partition and publishes its base64-preserved original key/value and error detail to `cdc.dlq`. The receipt is marked rejected only after the DLQ producer confirms delivery; then the offset may be committed. A failed Bronze, PostgreSQL, or DLQ operation leaves the input offset uncommitted for retry.

## Check one connector event

```powershell
Invoke-RestMethod -Uri http://localhost:8083/connectors/dataops-postgres-source/status

# Read an independent copy of the topic (the service consumer has its own group).
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:9092 --topic cdc.customers --from-beginning `
  --property print.key=true --timeout-ms 10000 --max-messages 1
```

The connector emits initial snapshot rows (`op=r`) before/alongside ongoing changes. For an exact controlled event, use the unique customer INSERT/UPDATE/DELETE workflow in [cdc_operations.md](cdc_operations.md) and query `dataops.cdc_events` by the controlled key.

## Security and operations

Set `CDC_DB_PASSWORD` and the existing application `POSTGRES_PASSWORD` in local `.env`, not in the connector JSON. The `EnvVarConfigProvider` resolves connector fields inside the Connect container. Kafka and Connect listeners are plaintext and intended only for isolated local development. Use authenticated, encrypted listeners and managed secret distribution before deploying outside localhost.

PostgreSQL logical slots retain WAL while a connector is stopped. Monitor slot activity and disk usage; do not delete the slot during routine restarts. If intentionally rebuilding a local connector/slot, pause the consumer and follow the reset steps in [cdc_operations.md](cdc_operations.md) to avoid skipping events.
