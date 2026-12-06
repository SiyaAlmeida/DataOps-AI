"""SQLAlchemy engine, session factory, and database connectivity checks."""

from collections.abc import Generator
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from backend.app.config import get_settings

settings = get_settings()

engine = create_engine(
    settings.sqlalchemy_database_uri,
    pool_pre_ping=True,
    pool_size=5,
    max_overflow=10,
    connect_args={"connect_timeout": 2},
    echo=settings.debug,
)

SessionLocal = sessionmaker(
    bind=engine,
    autocommit=False,
    autoflush=False,
    class_=Session,
)


class Base(DeclarativeBase):
    """Base declarative class for all ORM models."""


def get_connection() -> Generator[Any, None, None]:
    """Provide a read connection per request; write services use engine.begin()."""
    with engine.connect() as connection:
        yield connection


def get_db() -> Generator[Session, None, None]:
    """Provide the original ORM session dependency for existing integrations."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def check_database_connection() -> dict[str, str]:
    """Verify PostgreSQL connectivity via a lightweight SELECT 1 probe."""
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"status": "connected"}
    except SQLAlchemyError as exc:
        return {
            "status": "disconnected",
            "detail": str(exc.__class__.__name__),
        }
