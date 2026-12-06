"""Acknowledge, resolve, reopen, or ignore a persisted quality issue."""

import argparse
from pathlib import Path
from uuid import UUID

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("issue_id", type=UUID)
    parser.add_argument(
        "--status",
        choices=("open", "acknowledged", "resolved", "ignored"),
        required=True,
    )
    parser.add_argument("--notes")
    args = parser.parse_args()
    load_dotenv(PROJECT_ROOT / ".env")

    from backend.app.database import engine
    from data_quality.engine.repository import QualityRepository

    QualityRepository(engine).update_issue(args.issue_id, args.status, args.notes)
    print(f"Quality issue {args.issue_id} updated to {args.status}.")


if __name__ == "__main__":
    main()
