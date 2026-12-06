"""Run Silver cleaning and/or a Gold dimensional snapshot."""

import argparse
import logging

from backend.app.database import engine
from ingestion.config.source_config import get_dataset
from ingestion.utils.logging_config import configure_logging
from processing.python.gold.pipeline import GoldPipeline
from processing.python.silver.pipeline import SilverPipeline
from storage.object_store import ParquetObjectStore


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", choices=("silver", "gold", "all"), required=True)
    parser.add_argument("--dataset", help="Limit Silver processing to a configured dataset.")
    parser.add_argument("--full", action="store_true", help="Reprocess existing Bronze batches.")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    configure_logging(args.log_level)
    if args.dataset:
        get_dataset(args.dataset)
    store = ParquetObjectStore()
    store.ensure_bucket()
    if args.layer in {"silver", "all"}:
        result = SilverPipeline(store, engine).run(dataset=args.dataset, full=args.full)
        logging.getLogger(__name__).info("Silver transformation: %s", result)
    if args.layer in {"gold", "all"}:
        if args.dataset:
            raise ValueError("--dataset can only be used with --layer silver or --layer all (Gold is a full snapshot).")
        result = GoldPipeline(store, engine).run()
        logging.getLogger(__name__).info("Gold transformation: %s", result)


if __name__ == "__main__":
    main()
