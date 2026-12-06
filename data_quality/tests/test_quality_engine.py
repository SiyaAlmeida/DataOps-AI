"""Quality engine persistence contract and source-reader tests."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from data_quality.engine.quality_engine import QualityEngine, load_rule_config
from data_quality.engine.source_reader import (
    GOLD_TABLES,
    _latest_related_records,
    load_dataset,
)


class MemoryRepository:
    def __init__(self) -> None:
        self.schema = None
        self.volume = None
        self.persisted = []

    def latest_schema(self, dataset: str, layer: str):
        return self.schema

    def latest_volume(self, dataset: str, layer: str):
        return self.volume

    def persist_run(self, **kwargs: Any):
        self.persisted.append(kwargs)
        self.schema = kwargs["schema"]
        self.volume = max(
            (
                item["metric_value"]
                for item in kwargs["observations"]
                if item["metric_name"] == "volume.records"
            ),
            default=self.volume,
        )
        return uuid4()


def test_quality_engine_runs_rules_and_persists_results(
    tmp_path: Path, monkeypatch
) -> None:
    rules_path = tmp_path / "rules.yml"
    rules_path.write_text(
        "version: 1\ndatasets:\n  customers:\n    rules:\n"
        "      - id: test.customer.email\n"
        "        name: Email format\n"
        "        type: email\n"
        "        column: email\n"
        "        severity: medium\n",
        encoding="utf-8",
    )
    repository = MemoryRepository()
    engine = QualityEngine(repository, rules_path)
    now = datetime.now(UTC)

    result = engine.run(
        "customers",
        "silver",
        [{"_raw": {"id": "1", "email": "not-an-email", "updated_at": now}}],
        {},
    )

    assert result["status"] == "failed"
    assert result["results"][0]["records_failed"] == 1
    assert len(repository.persisted) == 1
    assert repository.persisted[0]["dataset"] == "customers"
    assert repository.persisted[0]["schema"]["email"] == "string"


def test_quality_engine_surfaces_unknown_rule_types(tmp_path: Path) -> None:
    rules_path = tmp_path / "rules.yml"
    rules_path.write_text(
        "version: 1\ndatasets:\n  customers:\n    rules:\n"
        "      - id: broken\n        name: Broken rule\n        type: not_a_rule\n        severity: low\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Unknown quality rule type"):
        QualityEngine(MemoryRepository(), rules_path).run("customers", "source", [], {})


def test_default_rules_execute_for_every_configured_dataset() -> None:
    config = load_rule_config()
    all_rules = [
        rule
        for dataset_config in config["datasets"].values()
        for rule in dataset_config["rules"]
    ]

    assert len({rule["id"] for rule in all_rules}) == len(all_rules)
    for dataset in config["datasets"]:
        result = QualityEngine(MemoryRepository()).run(
            dataset,
            "source",
            [],
            {name: [] for name in config["datasets"]},
        )
        assert result["status"] == "passed"


def test_source_and_gold_table_mappings_are_allowlisted(monkeypatch) -> None:
    class FakeResult:
        def mappings(self):
            return self

        def all(self):
            return [{"customer_id": "c1", "email": "x@example.test"}]

    class FakeConnection:
        def execute(self, query):
            assert "dbt_marts.dim_customers" in str(query)
            return FakeResult()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    class FakeEngine:
        def connect(self):
            return FakeConnection()

    rows = load_dataset("customers", "gold", object(), FakeEngine())

    assert rows == [{"id": "c1", "email": "x@example.test"}]
    assert set(GOLD_TABLES) == {"customers", "products", "orders", "payments"}


def test_related_medallion_records_keep_latest_primary_key_version() -> None:
    rows = _latest_related_records(
        "products",
        [
            {
                "_raw": {
                    "id": "p1",
                    "updated_at": "2025-01-01T00:00:00+00:00",
                    "price": "10.00",
                }
            },
            {
                "_raw": {
                    "id": "p1",
                    "updated_at": "2025-02-01T00:00:00+00:00",
                    "price": "12.00",
                }
            },
        ],
    )

    assert len(rows) == 1
    assert rows[0]["_raw"]["price"] == "12.00"
