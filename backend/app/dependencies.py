"""Shared FastAPI dependencies."""

from backend.app.config import Settings, get_settings
from backend.app.database import get_connection, get_db

__all__ = ["Settings", "get_connection", "get_db", "get_settings"]
