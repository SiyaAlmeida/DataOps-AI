"""Chunked CSV file connector."""

import csv
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from ingestion.sources.base_connector import SourceRecord, SourceRejection


class CsvSource:
    """Read CSV rows lazily and retain malformed rows as source rejections."""

    def __init__(
        self,
        path: Path | str,
        expected_fields: tuple[str, ...] = (),
        delimiter: str = ",",
        encoding: str = "utf-8-sig",
        chunk_size: int = 1000,
    ) -> None:
        self.path = Path(path)
        self.expected_fields = expected_fields
        self.delimiter = delimiter
        self.encoding = encoding
        self.chunk_size = chunk_size
        if len(delimiter) != 1:
            raise ValueError("CSV delimiter must be exactly one character.")
        if chunk_size < 1:
            raise ValueError("CSV chunk_size must be greater than zero.")

    def records(self, watermark: Mapping[str, Any] | None = None) -> Iterator[SourceRecord | SourceRejection]:
        del watermark
        if not self.path.is_file():
            raise FileNotFoundError(f"CSV source does not exist: {self.path}")
        with self.path.open("r", encoding=self.encoding, newline="") as stream:
            reader = csv.DictReader(stream, delimiter=self.delimiter, restkey="_extra_fields")
            headers = reader.fieldnames or []
            if not headers:
                raise ValueError(f"CSV source has no header row: {self.path}")
            missing = set(self.expected_fields).difference(headers)
            chunk: list[SourceRecord] = []
            found_rows = False
            for row_number, row in enumerate(reader, start=2):
                found_rows = True
                locator = f"{self.path}:{row_number}"
                if missing:
                    yield SourceRejection(dict(row), f"Missing required CSV columns: {', '.join(sorted(missing))}", locator)
                    continue
                if row.get("_extra_fields"):
                    yield SourceRejection(dict(row), "CSV row contains more fields than its header.", locator)
                    continue
                chunk.append(SourceRecord({key: value for key, value in row.items() if key is not None}, locator))
                if len(chunk) == self.chunk_size:
                    yield from chunk
                    chunk.clear()
            yield from chunk
            if missing and not found_rows:
                yield SourceRejection(
                    {"headers": headers},
                    f"Missing required CSV columns: {', '.join(sorted(missing))}",
                    str(self.path),
                )

    def rejected(self) -> Iterator[SourceRejection]:
        return iter(())
