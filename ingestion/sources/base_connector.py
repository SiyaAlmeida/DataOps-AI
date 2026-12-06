"""Shared source connector contracts and extraction error types."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class SourceRecord:
    """A record and its source-specific location."""

    data: Mapping[str, Any]
    locator: str


@dataclass(frozen=True)
class SourceRejection:
    """A record the connector could not parse, with a durable explanation."""

    payload: Mapping[str, Any]
    reason: str
    locator: str


class RecordSource(Protocol):
    """Contract implemented by CSV, JSON, PostgreSQL, and REST connectors."""

    def records(
        self, watermark: Mapping[str, Any] | None = None
    ) -> Iterator[SourceRecord | SourceRejection]:
        """Yield records or parse rejections newer than the optional watermark."""

    def rejected(self) -> Iterator[SourceRejection]:
        """Yield parse-level rejections encountered during extraction."""


class SourceConfigurationError(ValueError):
    """Raised when a source cannot be configured safely."""
