# CDC Operations and Testing

## Start, check, and stop

From the repository root in PowerShell:

```powershell
# Configure .env, then initialize PostgreSQL schema.
docker compose up -d postgres
python -m scripts.init_database

# Start only the CDC services.
docker compose --profile cdc up -d --build
docker compose --profile cdc ps
Invoke-RestMethod -Uri http://localhost:8083/connectors/dataops-postgres-source/status
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

# Stop streaming without deleting PostgreSQL/Kafka named volumes.
docker compose --profile cdc stop cdc-consumer debezium kafka
```

After migrations are applied, start Airflow separately if the optional CDC health DAG is needed:

```powershell
docker compose --profile airflow --profile cdc up -d --build
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags trigger cdc_health_monitoring
```

The DAG is manual by default. Set `CDC_HEALTH_SCHEDULE` to a cron expression to enable scheduled monitoring. Do not run Airflow as the CDC consumer.

## Controlled INSERT, UPDATE, DELETE demonstration

The following writes only a new test customer. It displays the generated UUID for later queries. The source schema has not-null `full_name` and `email` fields.

```powershell
$id = [guid]::NewGuid().ToString()
$email = "cdc-test-$id@example.test"
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "INSERT INTO source.customers (id, full_name, email) VALUES ('$id', 'CDC Phase 8 Test', '$email');"
Start-Sleep -Seconds 10

# Confirm the source event, committed Kafka offset, and Bronze object path.
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT dataset_name, operation, status, topic, partition_id, offset_id, bronze_path FROM dataops.cdc_events WHERE event_key::jsonb->>'id' = '$id' ORDER BY offset_id;"
Get-ChildItem "storage\bronze\cdc_customers" -Recurse -Filter *.parquet | Select-Object -First 10 FullName

# Update and verify the applied current-state row.
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "UPDATE source.customers SET full_name = 'CDC Phase 8 Updated', updated_at = now() WHERE id = '$id';"
Start-Sleep -Seconds 5
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT row_data, is_deleted, source_timestamp_ms, source_position FROM dataops.cdc_current_state WHERE dataset_name = 'customers' AND record_key::jsonb->>'id' = '$id';"

# Delete and confirm the explicit current-state tombstone.
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "DELETE FROM source.customers WHERE id = '$id';"
Start-Sleep -Seconds 5
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT is_deleted, row_data FROM dataops.cdc_current_state WHERE dataset_name = 'customers' AND record_key::jsonb->>'id' = '$id';"
```

`cdc_events` intentionally stores the receipt and Bronze path, not duplicate before/after payloads. Fetch the path for the test key and pass it to the storage API to inspect its before/after images:

```powershell
$path = docker compose exec -T postgres psql -U dataops_user -d dataops_ai -Atc "SELECT bronze_path FROM dataops.cdc_events WHERE event_key->>'id' = '$id' ORDER BY offset_id DESC LIMIT 1"
python -c "from storage.object_store import ParquetObjectStore; print(ParquetObjectStore().read_records('$path'))"
```

`dataops.cdc_current_state` contains the applied row or delete tombstone. The event stream can also be inspected independently with the `kafka-console-consumer` command in [debezium_cdc.md](debezium_cdc.md).

## Duplicate, restart, and offset recovery

```powershell
# Inspect the consumer's persisted coordinate and counters.
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT consumer_group, topic, partition_id, last_processed_offset, processed_at FROM dataops.cdc_consumer_offsets ORDER BY topic, partition_id;"
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT consumer_group, status, events_processed, events_rejected, duplicate_events, heartbeat_at, last_error FROM dataops.cdc_consumer_status;"

# Restart without deleting the Kafka group offsets or the event ledger.
docker compose --profile cdc restart cdc-consumer
```

Kafka delivery after restart resumes from broker-committed offsets. If the broker commit had failed after PostgreSQL persistence, the replay is recognized by the `(topic, partition, offset)` event ID, does not reapply current state, and is then committed. To replay a controlled topic deliberately, use a separate consumer group or stop the service and reset the group; resetting the production group's offsets is an operator action and can replay its retention window.

## Malformed-event and interruption checks

The consumer's parser and failure semantics are covered by mocked unit tests. Do not publish malformed data into source tables. For a live isolated test, publish a malformed JSON value to a scratch CDC topic using the Kafka console producer, subscribe a temporary consumer to that topic by setting `CDC_TOPICS`, then verify `cdc.dlq` and `bronze/cdc_unclassified`; restore `CDC_TOPICS` before starting the Debezium connector. Connector-owned topics are intentionally not modified by the default demonstration.

To simulate consumer interruption without losing the source event, stop the consumer before writing the controlled row, then restart it:

```powershell
docker compose --profile cdc stop cdc-consumer
# INSERT/UPDATE the dedicated test customer using the prior commands.
docker compose --profile cdc start cdc-consumer
```

The event stays on Kafka until the consumer processes and commits it. Monitor CDC, source database, and connector logs:

```powershell
docker compose logs --tail 200 cdc-consumer debezium kafka postgres
Invoke-RestMethod -Uri http://localhost:8083/connectors/dataops-postgres-source/status
docker compose exec postgres psql -U dataops_user -d dataops_ai -c "SELECT metric_name, metric_value, status, observed_at FROM dataops.dataset_observations WHERE dataset_name IN ('cdc','cdc_customers') ORDER BY observed_at DESC LIMIT 50;"
```

## Refresh dbt current-state marts

CDC updates feed the `dataops.cdc_current_state` overlay. dbt runs reconcile that overlay with the existing `spark_silver` baseline; the CDC service does not continuously launch dbt:

```powershell
python -m processing.dbt.run_dbt run
python -m processing.dbt.run_dbt test
```

The Compose CDC profile requires `python -m scripts.init_database` before its role/publication bootstrap. A PostgreSQL logical slot retains WAL during downtime; check available disk and connector lag before long stops. A single broker and one Connect worker are local development settings, not an HA/recovery design.
