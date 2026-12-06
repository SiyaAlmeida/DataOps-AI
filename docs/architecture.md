# DataOps AI — System Architecture

## 1. Problem Statement & Overview

**DataOps AI** is an end-to-end Data Engineering platform for automating data ingestion, transformation, storage, orchestration, and pipeline observability across an e-commerce domain (`customers`, `orders`, `order_items`, `products`, `payments`, `inventory`, `shipments`, `returns`).

The platform implements a **Medallion Architecture** (`Bronze` -> `Silver` -> `Gold`) and Apache Airflow orchestration. Phase 7 provides configurable quality rules, persisted historical results/issues, and deterministic freshness, volume, schema, and pipeline monitoring.

> **Scope Boundary:** DataOps AI is strictly focused on deterministic Data Engineering, pipeline reliability, and data quality. It intentionally excludes Machine Learning models, LLMs, RAG, chatbots, and Generative AI features.

---

## 2. Ten-Layer Architecture

### Layer 1: Source Systems (`ingestion/generators/`, `ingestion/sources/`, `streaming/`)
Simulates and connects to operational e-commerce systems across heterogeneous protocols:
- **OLTP PostgreSQL** (transactional orders, customers, payments)
- **Batch File Drops** (CSV and JSON exports for inventory, products, returns)
- **REST APIs** (shipment tracking and external fulfillment webhooks)
- **Event Streams (optional Phase 8)** (Kafka topics & Debezium CDC from PostgreSQL logical WAL)

### Layer 2: Data Ingestion (`ingestion/sources/`, `ingestion/loaders/`, `ingestion/watermark/`, `streaming/`)
The existing batch path extracts full or incremental records from CSV, JSON, PostgreSQL and REST sources using configured composite watermarks. The optional CDC path captures PostgreSQL logical changes through Debezium/Kafka in a separate consumer. Both preserve raw Bronze history; CDC does not replace or continuously invoke the batch pipeline.

### Layer 3: Data Processing (`processing/python/`, `processing/spark/`, `processing/dbt/`)
The existing reusable Python transformations remain supported. The optional Phase 6 path adds:
- **PySpark Bronze -> Silver:** Distributed Parquet processing, schema/type standardization, deduplication, domain and foreign-key validation, batch-partitioned Silver output, and explicit rejected records.
- **Spark current-state bridge:** A typed latest-row-per-key snapshot in PostgreSQL `spark_silver`, derived from retained Silver batches for SQL models.
- **dbt Silver -> marts:** Staging and intermediate views plus dimensional, fact, and aggregate models in separate `dbt_*` schemas. The existing Python Silver/Gold implementation is preserved and its `warehouse` outputs are not replaced.

### Layer 4: Data Lake & Warehouse (`storage/`, `infrastructure/postgres/`)
- **Data Lake:** Local filesystem or configured **MinIO** object storage stores partitioned **Apache Parquet** files for Bronze, Silver, and Gold. Bronze paths are immutable by batch.
- **Data Warehouse & Metadata Store:** **PostgreSQL** hosts `source`, `warehouse`, and `dataops` schemas. Warehouse dimensions/facts/marts, transformation lineage, CDC receipts/offsets, and CDC current-state overlay have versioned SQL migrations.

### Layer 5: Workflow Orchestration (`orchestration/`)
**Apache Airflow 2.10.5** DAGs coordinate source checks, batch ingestion, Bronze verification, Spark Silver processing, dbt transformations and tests, output validation gates, and task-attempt monitoring. An optional manual-by-default CDC DAG monitors Kafka, Debezium, and the standalone consumer; Airflow does not host a long-running Kafka consumer. A separate Airflow PostgreSQL metadata database stores scheduler state; application-level task and health records are written to the DataOps database. The Python transformation path remains available independently.

### Layer 6: Data Quality Engine (`data_quality/`)
The YAML-configured custom engine evaluates completeness, uniqueness, validity, referential/timestamp consistency, and generator-derived e-commerce rules. It persists each rule result and recurring issue in PostgreSQL; ingestion, Spark, and dbt retain their existing specialized validation and feed their outcomes into quality history rather than rerunning expensive checks. Invalid ingestion/Spark records continue to use their existing rejected-record/quarantine paths.

### Layer 7: Data Observability Engine (`data_quality/`)
Transparent configurable thresholds monitor dataset freshness, volume changes, schema changes, pipeline failure rate, retries, durations, and long-running task attempts. Schema snapshots and observations are persisted historically. Airflow runs quality gates after Bronze, Silver, and dbt, and the health DAG aggregates execution metadata. Optional webhook/SMTP notifications use environment configuration; no ML/anomaly model is used.

### Layer 8: Backend API (`backend/app/`)
**FastAPI** service backed by **SQLAlchemy 2.0**, **Pydantic v2**, and **PostgreSQL**. Versioned `/api/v1` endpoints expose actual pipeline/ingestion history, quality results and issue workflows, observability, lineage, and optional Airflow/CDC status. JWT bearer auth supports viewer/admin roles; service triggers reuse the existing Airflow DAGs.

### Layer 9: Frontend Monitoring Dashboard (`frontend/`)
**React + Vite + TypeScript + Tailwind CSS + Recharts + Lucide** single-page application giving data engineers visibility into pipeline health, Medallion layer status, quality rule pass rates, volume trends, and incident triage.

### Layer 10: Deployment & Infrastructure (`infrastructure/`, `docker-compose.yml`, `.github/`)
Containerized local and CI environments using **Docker**, **Docker Compose**, **Pytest**, and **GitHub Actions**. Services are staged in profiles so a 16 GB RAM Windows ARM64 workstation only runs lightweight core services (`postgres`, FastAPI, Vite) during early phases before enabling MinIO, Airflow, Spark, and Kafka.

---

## 3. End-to-End Data Flow Diagram

The existing Python medallion path remains:

```mermaid
flowchart LR
    SRC[CSV / JSON / PostgreSQL / REST] --> ING[ingestion.run]
    ING --> BRONZE[Immutable Bronze Parquet]
    BRONZE --> SILVER[Python Silver validation and standardization]
    SILVER -->|valid| SILVER_PARQUET[Silver Parquet]
    SILVER -->|invalid| QUARANTINE[Rejected Silver Parquet with reasons]
    SILVER_PARQUET --> GOLD[Python Gold snapshot]
    GOLD --> GOLD_PARQUET[Gold Parquet]
    GOLD --> WAREHOUSE[PostgreSQL warehouse schema]
    ING --> ING_META[dataops ingestion metadata]
    SILVER --> LINEAGE[dataops transformation lineage]
    GOLD --> LINEAGE
```

The optional Spark/dbt workflow uses the same Bronze inputs while preserving its own Silver and mart outputs:

```mermaid
flowchart LR
    BRONZE[Immutable Bronze Parquet] --> SPARK[PySpark validation and transforms]
    SPARK --> SILVER[Batch-scoped Silver Parquet]
    SPARK --> REJECT[Rejected Silver Parquet]
    SPARK --> SNAPSHOT[PostgreSQL spark_silver current snapshot]
    SNAPSHOT --> DBT[dbt staging and intermediate models]
    DBT --> MARTS[dbt_marts facts, dimensions and summaries]
    SPARK --> LINEAGE[dataops transformation lineage]
    AIRFLOW[Airflow] -. orchestrates .-> SPARK
    AIRFLOW -. orchestrates .-> DBT
```

```mermaid
flowchart LR
    subgraph L1["1. Source Systems"]
        PG_SRC["OLTP PostgreSQL"]
        FILES["CSV / JSON Feeds"]
        API_SRC["REST APIs"]
        CDC["PostgreSQL logical WAL"]
        DBZ["Debezium Connect"]
        KAFKA["Kafka cdc.* topics"]
        CDC_CONSUMER["Standalone CDC consumer"]
    end

    subgraph L2["2. Data Ingestion"]
        WM["Watermark Tracker"]
        LOAD["Batch ingestion"]
    end

    subgraph L4_LAKE["4a. Data Lake (Parquet / MinIO)"]
        BRONZE["Bronze Layer (Raw)"]
        SILVER["Silver Layer (Cleaned)"]
        GOLD_PARQ["Gold Layer (Curated Parquet)"]
    end

    subgraph L3["3. Data Processing"]
        PY_SPARK["Python ETL & PySpark"]
        DBT["dbt Core (SQL Models)"]
    end

    subgraph L4_DW["4b. PostgreSQL Data Warehouse & Metadata"]
        DW_GOLD["Gold Analytics Marts"]
        META_DB["Pipeline & Quality Metadata"]
    end

    subgraph L5["5. Workflow Orchestration"]
        AIRFLOW["Apache Airflow DAGs"]
    end

    subgraph L6_L7["6 & 7. Data Quality & Observability"]
        DQ["Checks, Profiling & Reconciliation"]
        OBS["Schema Drift, Volume & Freshness Monitors"]
    end

    subgraph L8_L9["8 & 9. Serving & UI"]
        FASTAPI["FastAPI Backend"]
        REACT["React + Vite Monitoring Dashboard"]
    end

    PG_SRC & FILES & API_SRC --> LOAD
    PG_SRC --> CDC --> DBZ --> KAFKA --> CDC_CONSUMER
    WM <--> LOAD
    LOAD --> BRONZE
    CDC_CONSUMER --> CDC_BRONZE[Immutable CDC event history]
    BRONZE --> PY_SPARK --> SILVER
    SILVER --> PY_GOLD[Python Gold snapshot] --> GOLD_PARQ --> DW_GOLD
    SILVER --> SPARK_SILVER[PostgreSQL spark_silver snapshot] --> DBT --> DBT_MARTS[PostgreSQL dbt_marts]
    CDC_CONSUMER --> CDC_STATE[dataops CDC current state] --> DBT

    AIRFLOW -. orchestrates .-> LOAD
    AIRFLOW -. orchestrates .-> PY_SPARK
    AIRFLOW -. orchestrates .-> DBT
    AIRFLOW -. runs gates .-> DQ
    AIRFLOW -. scheduled monitor .-> OBS

    BRONZE & SILVER & DW_GOLD --> DQ
    DQ --> OBS
    LOAD & PY_SPARK & DBT --> META_DB
    OBS --> META_DB
    META_DB --> FASTAPI --> REACT
```

The CDC path is isolated from batch ingestion and has explicit at-least-once semantics. A durable receipt ledger and deterministic Bronze event key make retries safe for the same Kafka coordinate; the Kafka offset is committed after durable writes. Kafka and PostgreSQL are not in a shared transaction, so exactly-once delivery is not claimed. dbt overlays CDC current state over the existing Spark Silver snapshot on its next run. See [cdc_architecture.md](cdc_architecture.md) for processing order, tombstone behavior, metadata, and recovery details.

---

## 4. Core vs. Advanced Technology Rollout

| Tier | Phase | Technologies | Hardware Impact (16 GB ARM64) |
| :--- | :--- | :--- | :--- |
| **Core** | Phases 1–4 | Python 3.12, PostgreSQL 16, SQLAlchemy 2.0, FastAPI, Pydantic, Pandas, React, Vite, Tailwind CSS, Pytest | Low (~1–2 GB RAM) |
| **Intermediate** | Phases 4–5 | MinIO, Apache Parquet (`pyarrow`), Apache Airflow, custom layer validation | Moderate (~3–4 GB RAM) |
| **Advanced** | Phase 6 and later | PySpark, dbt Core, Apache Kafka, Debezium CDC, expanded quality/observability | High — Spark/dbt/Airflow are optional; run selectively via Docker Compose profiles |
