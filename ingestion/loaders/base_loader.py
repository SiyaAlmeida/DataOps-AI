"""Reusable ingestion runner and record-level error isolation."""

import logging
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import Engine
from sqlalchemy.exc import IntegrityError

from ingestion.config.source_config import DatasetSpec
from ingestion.loaders.upsert import upsert_record
from ingestion.metadata.ingestion_tracker import IngestionTracker
from ingestion.sources.base_connector import RecordSource, SourceRecord, SourceRejection
from ingestion.validation.record_validator import RecordValidationError, validate_record
from ingestion.watermark.watermark_manager import (
    apply_lookback,
    cursor_from_record,
    cursor_order,
)
from ingestion.watermark.watermark_repository import WatermarkRepository

logger = logging.getLogger(__name__)


class BronzeRecordSink(Protocol):
    """Optional raw-record sink implemented by the Bronze storage layer."""

    def write(self, source_record: SourceRecord | SourceRejection) -> None:
        """Persist a source record before validation."""

    def flush(self) -> None:
        """Flush pending records at the end of extraction."""


class IngestionRunner:
    """Load one configured dataset while tracking retries, rejections, and cursors."""

    def __init__(self, engine: Engine, tracker: IngestionTracker | None = None) -> None:
        self.engine = engine
        self.tracker = tracker or IngestionTracker(engine)
        self.watermarks = WatermarkRepository(engine)

    def run(
        self,
        source: RecordSource,
        source_type: str,
        spec: DatasetSpec,
        mode: str = "full",
        lookback_seconds: int = 0,
        source_context: dict[str, Any] | None = None,
        bronze_writer: BronzeRecordSink | None = None,
        batch_ids: dict[str, UUID] | None = None,
    ) -> dict[str, Any]:
        if mode not in {"full", "incremental"}:
            raise ValueError("mode must be 'full' or 'incremental'.")
        if lookback_seconds < 0:
            raise ValueError("lookback_seconds cannot be negative.")
        if mode == "incremental" and (not spec.watermark_column or not spec.tie_breaker):
            raise ValueError(f"Dataset {spec.name!r} has no configured watermark/tie-breaker.")

        ids = batch_ids or self.tracker.start(source_type, spec, mode, source_context)
        previous = None
        before_text = None
        try:
            previous = self.watermarks.get(ids["dataset_id"], spec.watermark_column or "updated_at")
            before_text = self.watermarks.serialize(previous)
            extract_cursor = apply_lookback(previous, lookback_seconds) if mode == "incremental" else None
        except (Exception, KeyboardInterrupt) as exc:
            self.tracker.finish(ids, "failed", 0, 0, 0, 0, 0, before_text, None, str(exc))
            raise

        extracted = inserted = updated = rejected_count = skipped = 0
        max_cursor = previous
        seen: dict[tuple[Any, ...], dict[str, Any]] = {}
        pipeline_error: BaseException | None = None
        try:
            for source_record in source.records(extract_cursor if mode == "incremental" else None):
                extracted += 1
                if bronze_writer is not None:
                    bronze_writer.write(source_record)
                if isinstance(source_record, SourceRejection):
                    rejected_count += 1
                    self.tracker.reject(
                        ids["batch_id"],
                        ids["dataset_id"],
                        dict(source_record.payload),
                        source_record.reason,
                        source_record.locator,
                    )
                    self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
                    continue
                try:
                    normalized = validate_record(dict(source_record.data), spec)
                    if mode == "incremental" and not self._is_after_cursor(
                        normalized, extract_cursor, spec, inclusive=lookback_seconds > 0
                    ):
                        skipped += 1
                        self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
                        continue
                    record_key = tuple(normalized[key] for key in spec.primary_key)
                    if record_key in seen:
                        if seen[record_key] == normalized:
                            skipped += 1
                            self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
                            continue
                        raise RecordValidationError(
                            f"Conflicting duplicate primary key {record_key!r} within this batch."
                        )
                    seen[record_key] = normalized
                    outcome = upsert_record(self.engine, spec, normalized)
                    if outcome == "inserted":
                        inserted += 1
                    elif outcome == "updated":
                        updated += 1
                    else:
                        skipped += 1
                    if mode == "incremental":
                        candidate = cursor_from_record(
                            normalized, spec.watermark_column or "", spec.tie_breaker or ""
                        )
                        if max_cursor is None or cursor_order(candidate) > cursor_order(max_cursor):
                            max_cursor = candidate
                    self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
                except (RecordValidationError, IntegrityError) as exc:
                    rejected_count += 1
                    self.tracker.reject(
                        ids["batch_id"],
                        ids["dataset_id"],
                        dict(source_record.data),
                        str(exc),
                        source_record.locator,
                    )
                    self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
                    logger.warning(
                        "Rejected record for dataset %s at %s: %s",
                        spec.name,
                        source_record.locator,
                        exc,
                    )

        except (Exception, KeyboardInterrupt) as exc:
            pipeline_error = exc
            logger.exception("Ingestion extraction failed for dataset %s", spec.name)

        if bronze_writer is not None:
            try:
                bronze_writer.flush()
            except Exception as exc:
                pipeline_error = pipeline_error or exc
                logger.exception("Unable to persist Bronze records for dataset %s", spec.name)

        try:
            for rejection in source.rejected():
                rejected_count += 1
                extracted += 1
                self.tracker.reject(
                    ids["batch_id"],
                    ids["dataset_id"],
                    dict(rejection.payload),
                    rejection.reason,
                    rejection.locator,
                )
                self.tracker.progress(ids, extracted, inserted, updated, rejected_count, skipped)
        except (Exception, KeyboardInterrupt) as exc:
            pipeline_error = pipeline_error or exc
            logger.exception("Unable to persist rejected records for dataset %s", spec.name)

        successful = pipeline_error is None and rejected_count == 0
        after = max_cursor if successful and mode == "incremental" and max_cursor != previous else None
        status = "failed" if pipeline_error else "partial" if rejected_count else "succeeded"
        after_text = self.watermarks.serialize(after) if after else None
        try:
            self.tracker.finish(
                ids,
                status,
                extracted,
                inserted,
                updated,
                rejected_count,
                skipped,
                before_text,
                after_text,
                str(pipeline_error) if pipeline_error else None,
                watermark_dataset_id=ids["dataset_id"] if after else None,
                watermark_key=spec.watermark_column or "updated_at",
                watermark_cursor=after,
            )
        except Exception:
            logger.exception("Unable to finalize ingestion metadata for batch %s", ids["batch_id"])
            raise
        if pipeline_error:
            raise pipeline_error
        return {
            "status": status, "batch_id": str(ids["batch_id"]), "pipeline_id": str(ids["pipeline_id"]),
            "dataset_id": str(ids["dataset_id"]), "records_extracted": extracted,
            "records_inserted": inserted, "records_updated": updated, "records_rejected": rejected_count,
            "records_skipped": skipped, "watermark_before": before_text, "watermark_after": after_text,
        }

    @staticmethod
    def _is_after_cursor(
        record: Mapping[str, Any],
        cursor: dict[str, Any] | None,
        spec: DatasetSpec,
        inclusive: bool,
    ) -> bool:
        if cursor is None:
            return True
        if not spec.watermark_column or not spec.tie_breaker:
            return True
        value = record[spec.watermark_column]
        if not isinstance(value, datetime):
            return True
        current = cursor_from_record(record, spec.watermark_column, spec.tie_breaker)
        return cursor_order(current) >= cursor_order(cursor) if inclusive else cursor_order(current) > cursor_order(cursor)
