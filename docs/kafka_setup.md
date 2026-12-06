# Apache Kafka Local Setup

## Local topology

The optional Compose `cdc` profile runs a single-node Apache Kafka 3.9.1 broker in KRaft mode, one Debezium Kafka Connect worker, an ephemeral CDC role/publication initializer, a connector bootstrap task, and the standalone Python consumer. It does not start Airflow or Spark. Development topics use replication factor 1, three partitions, and seven-day retention; this is not a production cluster.

The local broker exposes `localhost:29092` to host tools and `kafka:9092` inside Compose. The broker and Connect heap are capped at 512 MiB each. Kafka receives CDC events directly from Debezium; the Python producer helper is used for the dead-letter topic. The producer uses `acks=all` and bounded retries. The consumer uses an explicit consumer group with auto-commit disabled.

The pinned Apache Kafka image (`apache/kafka:3.9.1`) and Debezium Connect image (`debezium/connect:2.7.3.Final`) have published Linux ARM64 manifests. Kafka's ARM64 image is listed on [Docker Hub](https://hub.docker.com/layers/apache/kafka/3.9.1/images/sha256-39bc3b30084ad6ab33ad2c9a525f15c942bf097b18cb2a1825afa6df3411f8b5); the Debezium ARM64 image is listed [here](https://hub.docker.com/layers/debezium/connect/2.7.3.Final/images/sha256-97865d3cc89c396d067a5452248730afb0e0f85215a100eab6e3f1747b078e4c). Docker Desktop must be configured for Linux containers. The Connect image is larger; allow several GB of RAM and start only profiles needed for the current phase.

## Start services

From the project root in PowerShell:

```powershell
Copy-Item .env.example .env
# Set POSTGRES_PASSWORD and CDC_DB_PASSWORD to local-only values in .env.
# Configure DATABASE_URL if required by the existing application.
python -m pip install -r backend\requirements.txt -r requirements-streaming.txt

# PostgreSQL must have the Phase 8 metadata migration and source tables first.
docker compose up -d postgres
python -m scripts.init_database

# Starts Kafka, Debezium, creates the publication and topics, registers the
# connector, then starts the independent consumer service.
docker compose --profile cdc up -d --build
docker compose --profile cdc ps
```

The consumer writes CDC Bronze Parquet beneath `storage\bronze\cdc_<dataset>`. For host-side Kafka tools use `KAFKA_BOOTSTRAP_SERVERS=localhost:29092`; Compose services use `kafka:9092`.

## Topic names and retention

The connector routes Debezium's original `cdc.source.<table>` topic names to:

```text
cdc.customers
cdc.products
cdc.orders
cdc.order_items
cdc.payments
cdc.inventory
cdc.shipments
cdc.returns
cdc.dlq
```

The topic manager creates CDC topics and `cdc.dlq` with `CDC_TOPIC_PARTITIONS` (default 3), `CDC_TOPIC_RETENTION_MS` (default 604800000), and one replica. Kafka auto-topic creation is also enabled for Connect's internal topics. Override these only for a controlled local test; the connector table include list remains limited to the eight existing `source` tables.

List topics and inspect service logs:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose logs --tail 100 kafka debezium cdc-consumer
```

Stop CDC services without deleting the persistent Kafka log volume:

```powershell
docker compose --profile cdc stop cdc-consumer cdc-bootstrap debezium kafka
```

`docker compose down` stops and removes the containers but retains named data volumes. Do not remove the Kafka volume unless intentionally discarding retained topic history. Database and Kafka Compose credentials are local development configuration; do not use these plaintext, single-node listeners for production.
