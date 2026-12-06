"""Environment-configured JWT authentication and password hashing."""

import base64
import hashlib
import hmac
import json
import secrets
from datetime import UTC, datetime, timedelta
from getpass import getpass
from typing import Any

from jose import JWTError, jwt

from backend.app.config import Settings, get_settings

ALGORITHM = "HS256"
PASSWORD_ITERATIONS = 600_000
ALLOWED_ROLES = {"admin", "viewer"}


def hash_password(password: str, salt: bytes | None = None) -> str:
    if len(password) < 12:
        raise ValueError("Passwords must contain at least 12 characters.")
    salt_value = salt or secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt_value, PASSWORD_ITERATIONS
    )
    return "$".join(
        (
            "pbkdf2_sha256",
            str(PASSWORD_ITERATIONS),
            base64.urlsafe_b64encode(salt_value).decode("ascii"),
            base64.urlsafe_b64encode(digest).decode("ascii"),
        )
    )


def verify_password(password: str, encoded: str) -> bool:
    try:
        scheme, iterations, salt_text, expected_text = encoded.split("$", 3)
        if scheme != "pbkdf2_sha256":
            return False
        salt = base64.urlsafe_b64decode(salt_text.encode("ascii"))
        expected = base64.urlsafe_b64decode(expected_text.encode("ascii"))
        actual = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt, int(iterations)
        )
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(actual, expected)


def configured_users(settings: Settings | None = None) -> dict[str, dict[str, str]]:
    config = settings or get_settings()
    try:
        raw: Any = json.loads(config.api_users_json)
    except json.JSONDecodeError as exc:
        raise ValueError("API_USERS_JSON must be a JSON object.") from exc
    if not isinstance(raw, dict):
        raise TypeError("API_USERS_JSON must be a JSON object.")
    users: dict[str, dict[str, str]] = {}
    for username, user in raw.items():
        if (
            not isinstance(username, str)
            or not username
            or not isinstance(user, dict)
            or not isinstance(user.get("password_hash"), str)
            or user.get("role") not in ALLOWED_ROLES
        ):
            raise ValueError(
                "Each API user must define a password_hash and role admin or viewer."
            )
        users[username] = {
            "password_hash": user["password_hash"],
            "role": str(user["role"]),
        }
    return users


def authenticate(username: str, password: str) -> dict[str, str] | None:
    user = configured_users().get(username)
    if user is None or not verify_password(password, user["password_hash"]):
        return None
    return {"username": username, "role": user["role"]}


def create_access_token(identity: dict[str, str]) -> str:
    settings = get_settings()
    if not settings.api_secret_key or len(settings.api_secret_key) < 32:
        raise RuntimeError("API_SECRET_KEY must contain at least 32 characters.")
    expires = datetime.now(UTC) + timedelta(minutes=settings.api_access_token_minutes)
    return jwt.encode(
        {"sub": identity["username"], "role": identity["role"], "exp": expires},
        settings.api_secret_key,
        algorithm=ALGORITHM,
    )


def decode_access_token(token: str) -> dict[str, str]:
    settings = get_settings()
    if not settings.api_secret_key or len(settings.api_secret_key) < 32:
        raise RuntimeError("API_SECRET_KEY must contain at least 32 characters.")
    payload = jwt.decode(token, settings.api_secret_key, algorithms=[ALGORITHM])
    username, role = payload.get("sub"), payload.get("role")
    if not isinstance(username, str) or role not in ALLOWED_ROLES:
        raise JWTError("Token identity or role is invalid.")
    return {"username": username, "role": role}


def main() -> None:
    """Print a password hash for insertion into API_USERS_JSON."""
    password = getpass("Password (minimum 12 characters): ")
    print(hash_password(password))


if __name__ == "__main__":
    main()
