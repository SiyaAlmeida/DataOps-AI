"""Register the versioned Debezium connector template with Kafka Connect."""

import argparse
import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

DEFAULT_CONFIG = (
    Path(__file__).resolve().parents[2]
    / "infrastructure"
    / "kafka"
    / "postgres-connector.json"
)


def connector_name(config_path: str | Path = DEFAULT_CONFIG) -> str:
    config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    return str(config["name"])


def register_connector(
    config_path: str | Path = DEFAULT_CONFIG,
    base_url: str | None = None,
    wait_seconds: int = 0,
) -> dict:
    endpoint = (
        base_url or os.getenv("DEBEZIUM_CONNECT_URL", "http://localhost:8083")
    ).rstrip("/")
    document = json.loads(Path(config_path).read_text(encoding="utf-8"))
    name = str(document["name"])
    config = document["config"]
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            request = Request(
                f"{endpoint}/connectors/{name}/config",
                headers={"Accept": "application/json"},
            )
            with urlopen(request, timeout=5) as response:
                exists = response.status == 200
        except HTTPError as exc:
            if exc.code != 404:
                detail = exc.read().decode("utf-8", errors="replace")
                raise RuntimeError(
                    f"Kafka Connect returned HTTP {exc.code}: {detail}"
                ) from exc
            exists = False
        except (URLError, TimeoutError, ConnectionError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)
            continue

        try:
            method = "PUT" if exists else "POST"
            url = (
                f"{endpoint}/connectors/{name}/config"
                if exists
                else f"{endpoint}/connectors"
            )
            body = config if exists else {"name": name, "config": config}
            request = Request(
                url,
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method=method,
            )
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            if exc.code == 409 and not exists:
                time.sleep(1)
                continue
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Kafka Connect returned HTTP {exc.code}: {detail}"
            ) from exc
        except (URLError, TimeoutError, ConnectionError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)


def connector_status(name: str | None = None, base_url: str | None = None) -> dict:
    endpoint = (
        base_url or os.getenv("DEBEZIUM_CONNECT_URL", "http://localhost:8083")
    ).rstrip("/")
    selected_name = name or connector_name()
    request = Request(f"{endpoint}/connectors/{selected_name}/status")
    try:
        with urlopen(request, timeout=10) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Connector status failed with HTTP {exc.code}: {detail}"
        ) from exc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--wait-seconds", type=int, default=0)
    parser.add_argument("--status", action="store_true")
    args = parser.parse_args()
    result = (
        connector_status(connector_name(args.config))
        if args.status
        else register_connector(args.config, wait_seconds=args.wait_seconds)
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
