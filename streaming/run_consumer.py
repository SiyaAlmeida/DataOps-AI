"""Start the standalone CDC Kafka consumer service."""

import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")


def _database_url() -> str:
    if url := os.getenv("DATABASE_URL"):
        return url
    username = os.getenv("POSTGRES_USER", "dataops_user")
    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise ValueError("Set DATABASE_URL or POSTGRES_PASSWORD for CDC storage.")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "dataops_ai")
    return URL.create(
        "postgresql+psycopg",
        username=username,
        password=password,
        host=host,
        port=int(port),
        database=database,
    ).render_as_string(hide_password=False)


def main() -> None:
    logging.basicConfig(
        level=os.getenv("CDC_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    from streaming.kafka.consumer import CdcConsumer
    from streaming.kafka.producer import create_producer
    from streaming.processors.cdc_processor import CdcProcessor
    from streaming.processors.cdc_repository import CdcRepository
    from streaming.storage.bronze_writer import CdcBronzeWriter

    engine = create_engine(
        _database_url(), pool_pre_ping=True, pool_size=2, max_overflow=2
    )
    group_id = os.getenv("CDC_CONSUMER_GROUP", "dataops-cdc-consumer")
    producer = create_producer()
    processor = CdcProcessor(
        CdcRepository(engine, group_id),
        CdcBronzeWriter(),
        dead_letter_producer=producer,
    )
    try:
        CdcConsumer(engine, processor).run()
    finally:
        producer.flush(timeout=int(os.getenv("CDC_DLQ_TIMEOUT_SECONDS", "10")))
        producer.close()
        engine.dispose()


if __name__ == "__main__":
    main()
