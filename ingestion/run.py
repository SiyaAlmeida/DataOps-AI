"""Run configured CSV, JSON, PostgreSQL, or REST ingestion jobs."""

import argparse
import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from dotenv import load_dotenv
from sqlalchemy import create_engine

from backend.app.database import engine as target_engine
from ingestion.config.source_config import get_dataset
from ingestion.loaders.base_loader import IngestionRunner
from ingestion.sources.api_source import ApiSource
from ingestion.sources.csv_source import CsvSource
from ingestion.sources.json_source import JsonSource
from ingestion.sources.postgres_source import PostgresSource
from ingestion.utils.logging_config import configure_logging
from processing.python.bronze.writer import BronzeBatchWriter
from storage.object_store import ParquetObjectStore

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, choices=("csv", "json", "postgres", "api"))
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--mode", choices=("full", "incremental"), default="full")
    parser.add_argument("--path", type=Path, help="CSV/JSON source path.")
    parser.add_argument("--delimiter", default=",")
    parser.add_argument("--encoding", default="utf-8-sig")
    parser.add_argument("--json-format", choices=("auto", "array", "jsonl"), default="auto")
    parser.add_argument("--source-schema", default="source")
    parser.add_argument("--source-table")
    parser.add_argument("--source-url-env", default="INGEST_SOURCE_DATABASE_URL")
    parser.add_argument("--api-url", default=os.getenv("INGEST_API_URL"))
    parser.add_argument("--api-token-env", default="INGEST_API_TOKEN")
    parser.add_argument("--records-path", default=os.getenv("INGEST_API_RECORDS_PATH"))
    parser.add_argument("--next-path", default=os.getenv("INGEST_API_NEXT_PATH"))
    parser.add_argument("--api-watermark-parameter", default=os.getenv("INGEST_API_WATERMARK_PARAMETER"))
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--max-pages", type=int, default=1000)
    parser.add_argument("--timeout", type=float, default=20)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--lookback-seconds", type=int, default=0)
    parser.add_argument("--log-level", default=os.getenv("INGEST_LOG_LEVEL", "INFO"))
    return parser.parse_args()


def create_source(args: argparse.Namespace, spec: Any) -> tuple[Any, Any, dict[str, Any]]:
    """Build a connector from CLI/environment settings and return owned resources."""
    owned_engine = None
    context: dict[str, Any] = {}
    if args.source == "csv":
        if not args.path:
            raise ValueError("--path is required for CSV ingestion.")
        return (
            CsvSource(args.path, tuple(sorted(spec.required)), args.delimiter, args.encoding, args.batch_size),
            None,
            {"path": str(args.path), "delimiter": args.delimiter, "encoding": args.encoding},
        )
    if args.source == "json":
        if not args.path:
            raise ValueError("--path is required for JSON ingestion.")
        return (
            JsonSource(args.path, tuple(sorted(spec.required)), args.json_format),
            None,
            {"path": str(args.path), "format": args.json_format},
        )
    if args.source == "postgres":
        source_url = os.getenv(args.source_url_env)
        if source_url:
            owned_engine = create_engine(source_url, pool_pre_ping=True)
            source_engine = owned_engine
        else:
            source_engine = target_engine
            context["source_connection"] = "target_database"
        source_table = args.source_table or spec.table
        source = PostgresSource(
            source_engine,
            args.source_schema,
            source_table,
            primary_key=spec.primary_key[0],
            watermark_column=spec.watermark_column,
            watermark_type=spec.fields.get(spec.watermark_column or ""),
            primary_key_type=spec.fields[spec.primary_key[0]],
            batch_size=args.batch_size,
        )
        context.update({"schema": args.source_schema, "table": source_table})
        return source, owned_engine, context
    if not args.api_url:
        raise ValueError("--api-url or INGEST_API_URL is required for REST API ingestion.")
    token = os.getenv(args.api_token_env)
    source = ApiSource(
        args.api_url,
        token=token,
        records_path=args.records_path,
        next_path=args.next_path,
        watermark_parameter=args.api_watermark_parameter,
        page_size=args.page_size,
        max_pages=args.max_pages,
        timeout=args.timeout,
        retries=args.retries,
    )
    parts = urlsplit(args.api_url)
    context.update({
        "url": urlunsplit((parts.scheme, parts.netloc, parts.path, "", "")),
        "records_path": args.records_path,
    })
    return source, None, context


def main() -> None:
    args = parse_args()
    configure_logging(args.log_level)
    spec = get_dataset(args.dataset)
    source, owned_engine, context = create_source(args, spec)
    try:
        runner = IngestionRunner(target_engine)
        store = ParquetObjectStore()
        store.ensure_bucket()
        ids = runner.tracker.start(args.source, spec, args.mode, context)
        source_type = args.source
        bronze_writer = BronzeBatchWriter(
            store, spec.name, source_type, ids["batch_id"], batch_size=args.batch_size
        )
        result = runner.run(
            source,
            args.source,
            spec,
            mode=args.mode,
            lookback_seconds=args.lookback_seconds,
            source_context=context,
            bronze_writer=bronze_writer,
            batch_ids=ids,
        )
        logger.info("Ingestion completed: %s", result)
    finally:
        if owned_engine is not None:
            owned_engine.dispose()
if __name__ == "__main__":
    main()
