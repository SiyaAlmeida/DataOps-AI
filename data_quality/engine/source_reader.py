"""Read configured source and medallion datasets for standalone quality checks."""

from collections.abc import Mapping
from datetime import UTC
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text

from data_quality.utils.quality_helpers import parse_timestamp, unwrap_record
from ingestion.config.source_config import DATASETS, get_dataset
from storage.object_store import ParquetObjectStore

GOLD_TABLES = {
    "customers": ("dim_customers", {"customer_id": "id"}),
    "products": ("dim_products", {"product_id": "id", "product_name": "name"}),
    "orders": ("fact_orders", {"order_id": "id"}),
    "payments": ("fact_payments", {"payment_id": "id"}),
}


def load_related_records(
    dataset: str,
    layer: str,
    store: ParquetObjectStore,
    engine: Engine,
    batch_id: UUID | None = None,
) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    rules = [
        rule
        for rule in _rules_for(dataset)
        if layer in rule.get("layers", ["source", "bronze", "silver", "gold"])
    ]
    dependencies = {
        rule.get("reference_dataset") or rule.get("related_dataset")
        for rule in rules
        if rule.get("reference_dataset") or rule.get("related_dataset")
    }
    all_names = {dataset, *dependencies}
    loaded: dict[str, list[dict[str, Any]]] = {}
    for name in all_names:
        if name not in DATASETS:
            raise ValueError(
                f"Unknown related dataset configured for quality: {name!r}."
            )
        selected_batch = (
            batch_id if name == dataset and layer in {"bronze", "silver"} else None
        )
        records = load_dataset(name, layer, store, engine, selected_batch)
        loaded[name] = (
            _latest_related_records(name, records)
            if name != dataset and layer in {"bronze", "silver"}
            else records
        )
    return loaded[dataset], {
        name: rows for name, rows in loaded.items() if name != dataset
    }


def load_dataset(
    dataset: str,
    layer: str,
    store: ParquetObjectStore,
    engine: Engine,
    batch_id: UUID | None = None,
) -> list[dict[str, Any]]:
    spec = get_dataset(dataset)
    if layer in {"bronze", "silver"}:
        records: list[dict[str, Any]] = []
        for path in store.list_parquet(layer, dataset):
            if batch_id and f"batch_id={batch_id}" not in path:
                continue
            records.extend(store.read_records(path))
        return records
    if layer == "source":
        with engine.connect() as connection:
            rows = (
                connection.execute(text(f"SELECT * FROM source.{spec.table}"))
                .mappings()
                .all()
            )
        return [dict(row) for row in rows]
    if layer == "gold":
        if dataset not in GOLD_TABLES:
            raise ValueError(
                f"Gold quality mapping is not configured for {dataset!r}; "
                f"available datasets: {', '.join(sorted(GOLD_TABLES))}."
            )
        table, aliases = GOLD_TABLES[dataset]
        with engine.connect() as connection:
            rows = (
                connection.execute(text(f"SELECT * FROM dbt_marts.{table}"))
                .mappings()
                .all()
            )
        return [_rename(dict(row), aliases) for row in rows]
    raise ValueError(f"Unsupported quality layer {layer!r}.")


def _rename(row: dict[str, Any], aliases: Mapping[str, str]) -> dict[str, Any]:
    return {aliases.get(column, column): value for column, value in row.items()}


def _rules_for(dataset: str) -> list[dict[str, Any]]:
    from data_quality.engine.quality_engine import load_rule_config

    return load_rule_config().get("datasets", {}).get(dataset, {}).get("rules", [])


def _latest_related_records(
    dataset: str, records: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    primary_key = get_dataset(dataset).primary_key
    latest: dict[tuple[str, ...], tuple[float, int, dict[str, Any]]] = {}
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        key = tuple(str(row.get(column)) for column in primary_key)
        timestamp = next(
            (
                parse_timestamp(row.get(column))
                for column in ("updated_at", "created_at")
                if parse_timestamp(row.get(column)) is not None
            ),
            None,
        )
        if timestamp is not None:
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=UTC)
            version = timestamp.timestamp()
        else:
            version = float(index)
        previous = latest.get(key)
        if previous is None or (version, index) >= previous[:2]:
            latest[key] = (version, index, envelope)
    return [value[2] for value in latest.values()]
