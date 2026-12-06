"""JSON array and JSON Lines file connector."""

import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from ingestion.sources.base_connector import SourceRecord, SourceRejection


class JsonSource:
    """Read a JSON array or JSONL file and capture malformed rows individually."""

    def __init__(
        self,
        path: Path | str,
        expected_fields: tuple[str, ...] = (),
        format: str = "auto",
    ) -> None:
        self.path = Path(path)
        self.expected_fields = expected_fields
        self.format = format
        if format not in {"auto", "array", "jsonl"}:
            raise ValueError("JSON format must be auto, array, or jsonl.")

    def records(self, watermark: Mapping[str, Any] | None = None) -> Iterator[SourceRecord | SourceRejection]:
        del watermark
        if not self.path.is_file():
            raise FileNotFoundError(f"JSON source does not exist: {self.path}")
        with self.path.open("r", encoding="utf-8-sig") as stream:
            first = self._first_content_char(stream)
            stream.seek(0)
            mode = self.format
            if mode == "auto":
                mode = "array" if first == "[" else "jsonl"
            if mode == "array":
                yield from self._array_records(stream)
            else:
                yield from self._jsonl_records(stream)

    @staticmethod
    def _first_content_char(stream: Any) -> str:
        while char := stream.read(1):
            if not char.isspace():
                return char
        return ""

    def _array_records(self, stream: Any) -> Iterator[SourceRecord | SourceRejection]:
        try:
            payload = json.load(stream)
        except json.JSONDecodeError as exc:
            stream.seek(0)
            yield SourceRejection(
                {"raw": stream.read()},
                f"Malformed JSON array: {exc.msg}",
                f"{self.path}:{exc.lineno}",
            )
            return
        if not isinstance(payload, list):
            yield SourceRejection({"value": payload}, "JSON root must be an array.", str(self.path))
            return
        for index, row in enumerate(payload, start=1):
            yield from self._record(row, f"{self.path}[{index}]")

    def _jsonl_records(self, stream: Any) -> Iterator[SourceRecord | SourceRejection]:
        for line_number, line in enumerate(stream, start=1):
            if not line.strip():
                continue
            locator = f"{self.path}:{line_number}"
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                yield SourceRejection({"raw": line.rstrip("\r\n")}, f"Malformed JSON: {exc.msg}", locator)
                continue
            yield from self._record(row, locator)

    def _record(self, row: Any, locator: str) -> Iterator[SourceRecord | SourceRejection]:
        if not isinstance(row, dict):
            yield SourceRejection({"value": row}, "JSON record must be an object.", locator)
            return
        missing = set(self.expected_fields).difference(row)
        if missing:
            yield SourceRejection(row, f"Missing required JSON fields: {', '.join(sorted(missing))}", locator)
            return
        yield SourceRecord(row, locator)

    def rejected(self) -> Iterator[SourceRejection]:
        return iter(())
