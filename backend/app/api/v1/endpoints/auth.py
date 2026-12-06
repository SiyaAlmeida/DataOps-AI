"""Authentication endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status

from backend.app.api.dependencies import CurrentUser, current_user
from backend.app.config import get_settings
from backend.app.schemas.common import TokenRequest, TokenResponse
from backend.app.security import (
    authenticate,
    configured_users,
    create_access_token,
)

router = APIRouter()


@router.post(
    "/token",
    response_model=TokenResponse,
    summary="Exchange username and password for a bearer token",
)
def create_token(credentials: TokenRequest) -> TokenResponse:
    settings = get_settings()
    try:
        users = configured_users(settings)
    except (TypeError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="API authentication configuration is invalid.",
        ) from exc
    if not users or not settings.api_secret_key or len(settings.api_secret_key) < 32:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="API authentication is not configured.",
        )
    identity = authenticate(credentials.username, credentials.password)
    if identity is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = create_access_token(identity)
    return TokenResponse(
        access_token=token,
        expires_in=settings.api_access_token_minutes * 60,
        role=identity["role"],
    )


@router.get("/me", summary="Return the authenticated API identity")
def get_me(
    user: Annotated[CurrentUser, Depends(current_user)],
) -> dict[str, str]:
    return user
