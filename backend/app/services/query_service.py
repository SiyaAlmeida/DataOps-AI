"""Parameterized SQL read helpers for API projections of existing metadata."""

from typing import Any

from sqlalchemy import Connection, text


def page(
    connection: Connection,
    query: str,
    count_query: str,
    params: dict[str, Any] | None = None,
    *,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    values = dict(params or {})
    values.update(limit=limit, offset=offset)
    rows = connection.execute(text(query), values).mappings().all()
    total = int(connection.execute(text(count_query), params or {}).scalar_one())
    return {
        "items": [dict(row) for row in rows],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


def one(
    connection: Connection, query: str, params: dict[str, Any] | None = None
) -> dict[str, Any] | None:
    row = connection.execute(text(query), params or {}).mappings().one_or_none()
    return dict(row) if row is not None else None


def redact_secrets(value: Any) -> Any:
    if isinstance(value, dict):
        redacted = {}
        for key, item in value.items():
            if any(
                marker in str(key).lower()
                for marker in (
                    "password",
                    "secret",
                    "token",
                    "credential",
                    "api_key",
                    "connection",
                    "dsn",
                    "url",
                    "uri",
                )
            ):
                redacted[key] = "[REDACTED]"
            else:
                redacted[key] = redact_secrets(item)
        return redacted
    if isinstance(value, list):
        return [redact_secrets(item) for item in value]
    return value
