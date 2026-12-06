"""Initialize project schemas and tables from the versioned SQL definition."""

from pathlib import Path

from backend.app.database import engine

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "infrastructure" / "postgres"


def initialize_database() -> None:
    """Apply the idempotent initial schema in a single transaction."""
    with engine.begin() as connection:
        for migration in sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9]_*.sql")):
            sql_script = migration.read_text(encoding="utf-8")
            statements = [statement.strip() for statement in sql_script.split(";") if statement.strip()]
            for statement in statements:
                connection.exec_driver_sql(statement)


if __name__ == "__main__":
    initialize_database()
    print(f"Initialized PostgreSQL schemas from migrations in {MIGRATIONS_DIR}.")
