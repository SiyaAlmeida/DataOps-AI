"""REST API connector with link/page pagination and bounded retry handling."""

import json
import time
from collections.abc import Iterator, Mapping
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen

from ingestion.sources.base_connector import (
    SourceConfigurationError,
    SourceRecord,
    SourceRejection,
)


class ApiSource:
    """Fetch structured records from a REST endpoint without embedding secrets."""

    def __init__(
        self,
        url: str,
        token: str | None = None,
        records_path: str | None = None,
        next_path: str | None = None,
        watermark_parameter: str | None = None,
        page_parameter: str = "page",
        page_size_parameter: str = "page_size",
        page_size: int = 100,
        max_pages: int = 1000,
        timeout: float = 20,
        retries: int = 3,
        retry_delay: float = 0.5,
    ) -> None:
        parsed_url = urlsplit(url)
        if parsed_url.scheme not in {"http", "https"} or not parsed_url.netloc:
            raise SourceConfigurationError("API URL must be an absolute HTTP(S) URL.")
        if parsed_url.username or parsed_url.password:
            raise SourceConfigurationError("API credentials must use environment-based authentication, not URL userinfo.")
        if min(page_size, max_pages, retries + 1) < 1 or timeout <= 0 or retry_delay < 0:
            raise ValueError("API pagination, retry, and timeout settings must be positive.")
        self.url = url
        self.token = token
        self.records_path = records_path
        self.next_path = next_path
        self.watermark_parameter = watermark_parameter
        self.page_parameter = page_parameter
        self.page_size_parameter = page_size_parameter
        self.page_size = page_size
        self.max_pages = max_pages
        self.timeout = timeout
        self.retries = retries
        self.retry_delay = retry_delay

    def records(self, watermark: Mapping[str, Any] | None = None) -> Iterator[SourceRecord | SourceRejection]:
        initial_params = {self.page_parameter: "1", self.page_size_parameter: str(self.page_size)}
        if watermark and self.watermark_parameter:
            initial_params[self.watermark_parameter] = str(watermark["value"])
        next_url: str | None = self._with_query(self.url, initial_params)
        page = 0
        while next_url:
            if page >= self.max_pages:
                raise RuntimeError(f"API pagination exceeded configured max_pages={self.max_pages}.")
            payload = self._fetch(next_url)
            rows = self._at_path(payload, self.records_path) if self.records_path else payload
            if not isinstance(rows, list):
                raise TypeError("API records payload must be a JSON array.")
            for index, row in enumerate(rows):
                locator = f"{self._safe_url(next_url)}#record-{index}"
                if isinstance(row, dict):
                    yield SourceRecord(row, locator)
                else:
                    yield SourceRejection({"value": row}, "API record must be an object.", locator)
            page += 1
            next_value = self._at_path(payload, self.next_path) if self.next_path else None
            if isinstance(next_value, str) and next_value:
                candidate_url = urljoin(next_url, next_value)
                if urlsplit(candidate_url)[:2] != urlsplit(self.url)[:2]:
                    raise RuntimeError("API pagination link changed origin; refusing to forward credentials.")
                next_url = candidate_url
            elif next_value is True or not self.next_path and len(rows) == self.page_size:
                params = {
                    self.page_parameter: str(page + 1),
                    self.page_size_parameter: str(self.page_size),
                }
                if watermark and self.watermark_parameter:
                    params[self.watermark_parameter] = str(watermark["value"])
                next_url = self._with_query(self.url, params)
            else:
                next_url = None

    def _fetch(self, url: str) -> Any:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        for attempt in range(self.retries + 1):
            request = Request(url, headers=headers)
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    return json.loads(response.read().decode("utf-8"))
            except HTTPError as exc:
                if (exc.code == 429 or 500 <= exc.code < 600) and attempt < self.retries:
                    retry_after = exc.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after and retry_after.isdigit() else self.retry_delay * (2**attempt)
                    time.sleep(delay)
                    continue
                raise RuntimeError(f"API request failed with HTTP {exc.code}: {self._safe_url(url)}") from exc
            except (URLError, TimeoutError, json.JSONDecodeError) as exc:
                if attempt < self.retries:
                    time.sleep(self.retry_delay * (2**attempt))
                    continue
                raise RuntimeError(f"API request failed after {self.retries + 1} attempts: {self._safe_url(url)}") from exc
        raise RuntimeError("API retry loop exited unexpectedly.")

    @staticmethod
    def _at_path(value: Any, path: str | None) -> Any:
        if path is None:
            return value
        current = value
        for key in path.split("."):
            if not isinstance(current, dict) or key not in current:
                return None
            current = current[key]
        return current

    @staticmethod
    def _with_query(url: str, values: Mapping[str, str]) -> str:
        parts = urlsplit(url)
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        query.update(values)
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))

    @staticmethod
    def _safe_url(url: str) -> str:
        parts = urlsplit(url)
        host = f"[{parts.hostname}]" if parts.hostname and ":" in parts.hostname else parts.hostname or ""
        netloc = f"{host}:{parts.port}" if parts.port else host
        return urlunsplit((parts.scheme, netloc, parts.path, "", ""))

    def rejected(self) -> Iterator[SourceRejection]:
        return iter(())
