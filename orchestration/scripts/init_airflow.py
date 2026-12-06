"""Initialize Airflow metadata and create the configured local administrator once."""

import json
import os
import subprocess
import sys


def run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["airflow", *arguments],
        check=True,
        capture_output=True,
        text=True,
    )


def main() -> None:
    username = os.environ["AIRFLOW_ADMIN_USERNAME"]
    password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
    run("db", "migrate")
    listed_users = json.loads(run("users", "list", "--output", "json").stdout)
    users = listed_users.get("users", []) if isinstance(listed_users, dict) else listed_users
    if any(user.get("username") == username for user in users):
        return
    run(
        "users",
        "create",
        "--username",
        username,
        "--password",
        password,
        "--firstname",
        os.getenv("AIRFLOW_ADMIN_FIRSTNAME", "DataOps"),
        "--lastname",
        os.getenv("AIRFLOW_ADMIN_LASTNAME", "Admin"),
        "--role",
        "Admin",
        "--email",
        os.getenv("AIRFLOW_ADMIN_EMAIL", "admin@example.local"),
    )


if __name__ == "__main__":
    try:
        main()
    except (KeyError, json.JSONDecodeError, subprocess.CalledProcessError) as exc:
        print(f"Airflow initialization failed: {exc}", file=sys.stderr)
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            print(exc.stderr, file=sys.stderr)
        sys.exit(1)
