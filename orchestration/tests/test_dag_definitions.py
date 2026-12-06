"""Airflow DAG parsing and dependency contracts."""

from itertools import pairwise

import pytest

pytest.importorskip("airflow")

from orchestration.dags.bronze_ingestion_dag import dag as bronze_dag
from orchestration.dags.bronze_to_silver_dag import dag as silver_dag
from orchestration.dags.cdc_health_monitoring_dag import dag as cdc_health_dag
from orchestration.dags.full_data_pipeline_dag import dag as full_dag
from orchestration.dags.pipeline_health_monitoring_dag import dag as health_dag
from orchestration.dags.silver_to_gold_dag import dag as gold_dag
from orchestration.dags.source_ingestion_dag import dag as ingestion_dag


def test_all_seven_dags_parse_and_have_unique_ids() -> None:
    dags = [
        ingestion_dag,
        bronze_dag,
        silver_dag,
        gold_dag,
        full_dag,
        health_dag,
        cdc_health_dag,
    ]
    assert len({dag.dag_id for dag in dags}) == 7
    assert all(dag.tasks for dag in dags)
    assert cdc_health_dag.schedule is None
    assert cdc_health_dag.get_task("inspect_cdc_health").retries == 0


def test_full_pipeline_has_required_linear_gates() -> None:
    expected = [
        "source_availability_check",
        "data_ingestion",
        "ingestion_validation",
        "bronze_storage",
        "bronze_validation",
        "bronze_quality_check",
        "spark_silver_transformation",
        "silver_validation",
        "silver_quality_check",
        "dbt_transformations",
        "dbt_data_quality_tests",
        "gold_validation",
        "gold_quality_check",
        "pipeline_completion",
    ]
    assert [task.task_id for task in full_dag.topological_sort()] == expected
    for upstream, downstream in pairwise(expected):
        assert downstream in full_dag.get_task(upstream).downstream_task_ids


def test_silver_to_gold_refreshes_spark_snapshot_before_dbt() -> None:
    expected = [
        "identify_bronze_objects",
        "spark_silver_transformation",
        "silver_validation",
        "silver_quality_check",
        "dbt_transformations",
        "dbt_data_quality_tests",
        "gold_output_validation",
        "gold_quality_check",
    ]
    assert [task.task_id for task in gold_dag.topological_sort()] == expected


def test_validation_tasks_are_not_retried_as_permanent_input_errors() -> None:
    assert full_dag.get_task("source_availability_check").retries == 0
    assert full_dag.get_task("ingestion_validation").retries == 0
    assert full_dag.get_task("bronze_validation").retries == 0
    assert full_dag.get_task("silver_validation").retries == 0
    assert full_dag.get_task("gold_validation").retries == 0
