"""Run dbt commands with credentials loaded from the project .env file."""

import argparse
import logging
import os
import subprocess
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT = Path(__file__).resolve().parent
logger = logging.getLogger(__name__)


def run_dbt(command: str, select: str | None = None) -> str:
    if command not in {"debug", "parse", "compile", "run", "test", "build"}:
        raise ValueError(f"Unsupported dbt command: {command}")
    load_dotenv(PROJECT_ROOT / ".env")
    environment = os.environ.copy()
    environment["DBT_PROFILES_DIR"] = str(DBT_PROJECT)
    target_path = environment.get("DBT_TARGET_PATH", str(DBT_PROJECT / "target"))
    log_path = environment.get("DBT_LOG_PATH", str(DBT_PROJECT / "logs"))
    argv = [
        "dbt",
        command,
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(DBT_PROJECT),
        "--target",
        "dev",
        "--target-path",
        target_path,
        "--log-path",
        log_path,
    ]
    if select:
        argv.extend(["--select", select])
    completed = subprocess.run(
        argv,
        cwd=PROJECT_ROOT,
        env=environment,
        text=True,
        capture_output=True,
        check=False,
        timeout=int(os.getenv("DBT_COMMAND_TIMEOUT_SECONDS", "3600")),
    )
    output = "\n".join(
        part for part in (completed.stdout, completed.stderr) if part
    ).strip()
    if completed.returncode:
        logger.error("dbt %s failed:\n%s", command, output[-8000:])
        raise RuntimeError(f"dbt {command} exited with code {completed.returncode}.")
    logger.info("dbt %s completed:\n%s", command, output[-4000:])
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=("debug", "parse", "compile", "run", "test", "build")
    )
    parser.add_argument("--select")
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("DBT_LOG_LEVEL", "INFO"))
    run_dbt(args.command, args.select)


if __name__ == "__main__":
    main()
