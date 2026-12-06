"""Generate and load clean e-commerce data or export isolated bad-data batches."""

import argparse
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import text

from backend.app.database import engine
from ingestion.generators.data_quality import generate_corrupted_batches
from ingestion.generators.ecommerce import (
    EcommerceDataGenerator,
    GenerationConfig,
    record_counts,
)
from ingestion.loaders.postgres import insert_dataset, upsert_dataset

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _json_default(value: Any) -> str:
    if isinstance(value, (datetime, UUID, Decimal)):
        return value.isoformat() if isinstance(value, datetime) else str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}.")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("initial", "incremental", "updates", "corrupt"), default="initial")
    parser.add_argument("--customers", type=int, default=100, help="Initial customer count.")
    parser.add_argument("--products", type=int, default=50, help="Initial product count.")
    parser.add_argument("--orders", type=int, default=250, help="Initial/incremental order count.")
    parser.add_argument("--count", type=int, default=10, help="Number of records to update.")
    parser.add_argument("--min-items", type=int, default=1)
    parser.add_argument("--max-items", type=int, default=5)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "storage" / "sample_data" / "corrupted")
    return parser.parse_args()


def _load_existing_context() -> tuple[list[dict[str, Any]], list[UUID]]:
    with engine.connect() as connection:
        customers = [
            {"id": row.id, "full_name": row.full_name, "email": row.email, "phone": row.phone,
             "created_at": row.created_at, "updated_at": row.updated_at}
            for row in connection.execute(text(
                "SELECT id, full_name, email, phone, created_at, updated_at FROM source.customers"
            )).mappings()
        ]
        products = [
            dict(row)
            for row in connection.execute(text(
                "SELECT id, sku, name, category, price, cost, is_active, created_at, updated_at "
                "FROM source.products"
            )).mappings()
        ]
    return products, [customer["id"] for customer in customers]


def _write_corrupted_batches(generator: EcommerceDataGenerator, output_dir: Path) -> None:
    clean = generator.generate_initial(GenerationConfig(customers=1, products=1, orders=1, max_items_per_order=1))
    batches = generate_corrupted_batches(
        clean["customers"][0], clean["orders"][0], clean["payments"][0]
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, batch in batches.items():
        target = output_dir / f"{name}.jsonl"
        target.write_text(
            json.dumps(batch, default=_json_default, separators=(",", ":")) + "\n",
            encoding="utf-8",
        )
    print(f"Wrote {len(batches)} separate corrupted test batches to {output_dir}.")


def main() -> None:
    args = _parse_args()
    generator = EcommerceDataGenerator(seed=args.seed)

    if args.mode == "corrupt":
        _write_corrupted_batches(generator, args.output_dir)
        return

    if args.mode == "initial":
        dataset = generator.generate_initial(
            GenerationConfig(
                customers=args.customers,
                products=args.products,
                orders=args.orders,
                min_items_per_order=args.min_items,
                max_items_per_order=args.max_items,
            )
        )
        counts = insert_dataset(engine, dataset)
    elif args.mode == "incremental":
        products, customer_ids = _load_existing_context()
        dataset = generator.generate_incremental(
            customer_ids,
            products,
            args.orders,
            args.min_items,
            args.max_items,
        )
        counts = insert_dataset(engine, dataset)
    else:
        products, customer_ids = _load_existing_context()
        if not products or not customer_ids:
            raise RuntimeError("Generate initial data before creating update records.")
        with engine.connect() as connection:
            customers = [
                dict(row)
                for row in connection.execute(text(
                    "SELECT id, full_name, email, phone, created_at, updated_at "
                    "FROM source.customers ORDER BY id LIMIT :limit"
                ), {"limit": args.count}).mappings()
            ]
            selected_products = products[:args.count]
        dataset = generator.generate_updates(customers, selected_products, args.count)
        counts = upsert_dataset(engine, dataset)

    print(f"Mode: {args.mode}; rows processed: {record_counts(dataset)}; rows affected: {counts}")


if __name__ == "__main__":
    main()
