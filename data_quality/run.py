"""Run quality rules against a source or medallion dataset."""

import argparse
import json
import logging
import os
from pathlib import Path
from uuid import UUID

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True)
    parser.add_argument(
        "--layer", choices=("source", "bronze", "silver", "gold"), required=True
    )
    parser.add_argument("--batch-id")
    parser.add_argument("--pipeline-run-id")
    args = parser.parse_args()
    load_dotenv(PROJECT_ROOT / ".env")
    logging.basicConfig(level=os.getenv("QUALITY_LOG_LEVEL", "INFO"))

    from backend.app.database import engine
    from data_quality.engine.quality_engine import QualityEngine
    from data_quality.engine.repository import QualityRepository
    from data_quality.engine.source_reader import load_related_records
    from storage.object_store import ParquetObjectStore

    batch_id = UUID(args.batch_id) if args.batch_id else None
    pipeline_run_id = UUID(args.pipeline_run_id) if args.pipeline_run_id else None
    records, related = load_related_records(
        args.dataset, args.layer, ParquetObjectStore(), engine, batch_id
    )
    result = QualityEngine(QualityRepository(engine)).run(
        args.dataset,
        args.layer,
        records,
        related,
        batch_id=batch_id,
        pipeline_run_id=pipeline_run_id,
        pipeline_execution_ref=args.pipeline_run_id,
    )
    print(json.dumps(result, indent=2, default=str))
    blocking = {
        value.strip().lower()
        for value in os.getenv("QUALITY_BLOCKING_SEVERITIES", "critical").split(",")
        if value.strip()
    }
    if any(
        item["status"] in {"failed", "error"} and item["severity"] in blocking
        for item in result["results"]
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
