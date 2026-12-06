"""Common API request and response schemas."""

from typing import Any, Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class PageResponse(BaseModel, Generic[T]):
    items: list[T]
    total: int
    limit: int
    offset: int


class ErrorDetail(BaseModel):
    code: str
    message: str
    request_id: str | None = None
    details: Any | None = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


class TokenRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [{"username": "admin", "password": "replace-me"}]
        }
    )
    username: str = Field(min_length=1, max_length=160)
    password: str = Field(min_length=1, max_length=1024)


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int
    role: str


class IngestionTrigger(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "source": "postgres",
                    "dataset": "orders",
                    "mode": "incremental",
                    "lookback_seconds": 0,
                }
            ]
        }
    )
    source: str = Field(pattern=r"^(postgres|csv|json|api)$")
    dataset: str = Field(pattern=r"^[a-z_]{1,64}$")
    mode: str = Field(default="incremental", pattern=r"^(full|incremental)$")
    lookback_seconds: int = Field(default=0, ge=0, le=31_536_000)


class IssueUpdate(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "status": "acknowledged",
                    "notes": "Assigned to the data engineering team.",
                }
            ]
        }
    )
    status: str = Field(pattern=r"^(open|acknowledged|resolved|ignored)$")
    notes: str | None = Field(default=None, max_length=4000)


class QueryItem(BaseModel):
    model_config = ConfigDict(extra="allow")
