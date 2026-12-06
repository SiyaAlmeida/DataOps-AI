"""Prepare CDC topics and register the PostgreSQL connector."""

import argparse
import json
import time

from streaming.debezium.connector_config import connector_status, register_connector
from streaming.kafka.topic_manager import ensure_topics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait-seconds", type=int, default=180)
    args = parser.parse_args()
    topics = ensure_topics()
    register_connector(wait_seconds=args.wait_seconds)
    deadline = time.monotonic() + args.wait_seconds
    while True:
        status = connector_status()
        connector_state = status.get("connector", {}).get("state")
        task_states = [item.get("state") for item in status.get("tasks", [])]
        if connector_state == "RUNNING" and all(
            state == "RUNNING" for state in task_states
        ):
            print(json.dumps({"topics": topics, "connector": status}, indent=2))
            return
        if connector_state == "FAILED" or any(
            state == "FAILED" for state in task_states
        ):
            raise RuntimeError(f"Debezium connector failed to start: {status}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Debezium connector did not become healthy: {status}")
        time.sleep(3)


if __name__ == "__main__":
    main()
