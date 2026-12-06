"""CDC connector, topic, consumer, lag, and event statistics."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import Connection, text

from backend.app.database import engine, get_connection
from backend.app.services.query_service import page

router = APIRouter()


@router.get("/connectors", response_model=dict[str, Any])
def connectors(
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    result = page(
        connection,
        "SELECT connector_name, connector_type, status, topic_prefix, last_checked_at, "
        "connector_state, error_detail, updated_at FROM dataops.cdc_connectors "
        "ORDER BY connector_name LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.cdc_connectors",
        limit=limit,
        offset=offset,
    )
    for connector in result["items"]:
        connector.pop("connector_state", None)
        connector.pop("error_detail", None)
    return result


@router.get("/consumer")
def consumer_status(
    connection: Annotated[Connection, Depends(get_connection)],
) -> dict[str, Any]:
    row = (
        connection.execute(
            text(
                "SELECT consumer_group, status, host_name, started_at, heartbeat_at, "
                "events_processed, events_rejected, duplicate_events, last_event_at, last_error "
                "FROM dataops.cdc_consumer_status ORDER BY heartbeat_at DESC LIMIT 1"
            )
        )
        .mappings()
        .one_or_none()
    )
    return (
        {"status": "not_started", "consumer": None}
        if row is None
        else {
            "status": "available",
            "consumer": dict(row),
        }
    )


@router.get("/events")
def cdc_events(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    event_status: str | None = Query(
        None, alias="status", pattern="^(processed|rejected|duplicate)$"
    ),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    for column, value, key in (
        ("dataset_name", dataset, "dataset"),
        ("status", event_status, "status"),
    ):
        if value is not None:
            filters.append(f"{column} = :{key}")
            params[key] = value
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT event_id, dataset_name, operation, event_key, topic, partition_id, "
        "offset_id, event_timestamp, source_timestamp_ms, status, bronze_path, "
        "error_detail, received_at, processed_at FROM dataops.cdc_events "
        f"WHERE {where} ORDER BY received_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.cdc_events WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/topics")
def topic_status() -> dict[str, Any]:
    try:
        from kafka.admin import KafkaAdminClient
        from kafka.errors import KafkaError

        from streaming.kafka.kafka_config import bootstrap_servers, cdc_topics
    except ImportError as exc:
        return {
            "status": "unavailable",
            "detail": type(exc).__name__,
            "topics": [],
        }

    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers(), request_timeout_ms=5000
        )
        try:
            available = set(admin.list_topics())
        finally:
            admin.close()
        expected = cdc_topics()
        return {
            "status": "available",
            "topics": [
                {"name": topic, "available": topic in available} for topic in expected
            ],
        }
    except (ImportError, OSError, TimeoutError, ValueError, KafkaError) as exc:
        return {
            "status": "unavailable",
            "detail": type(exc).__name__,
            "topics": [],
        }


@router.get("/health")
def cdc_health() -> dict[str, Any]:
    try:
        from streaming.monitoring import check_cdc_health

        result = check_cdc_health(engine)
        if result.get("lag", {}).get("lag") == -1:
            result["status"] = "unavailable"
        return result
    except (ImportError, OSError, TimeoutError, RuntimeError, ValueError) as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "service": "cdc",
                "status": "unavailable",
                "reason": type(exc).__name__,
            },
        ) from exc
