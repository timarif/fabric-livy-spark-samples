from __future__ import annotations

from pathlib import Path

import pytest
from airflow.models import DAG, DagBag


@pytest.fixture(scope="module")
def dag() -> DAG:
    root = Path(__file__).resolve().parents[1]
    dagbag = DagBag(dag_folder=str(root / "dags"), include_examples=False)
    assert not dagbag.import_errors
    return dagbag.dags["fabric_livy_jar_python_e2e"]


def test_dag_contains_expected_tasks(dag: DAG) -> None:
    assert {task.task_id for task in dag.tasks} == {
        "stage_artifacts",
        "run_python_batch",
        "run_java_jar_batch",
        "run_livy_session",
        "validate_python_output",
        "validate_java_output",
        "validate_session_output",
        "summarize_results",
    }


def test_dag_wires_independent_batch_branches(dag: DAG) -> None:
    assert dag.get_task("stage_artifacts").downstream_task_ids == {
        "run_python_batch",
        "run_java_jar_batch",
    }
    assert dag.get_task("run_python_batch").downstream_task_ids == {
        "validate_python_output"
    }
    assert dag.get_task("run_java_jar_batch").downstream_task_ids == {
        "validate_java_output"
    }
    assert dag.get_task("run_livy_session").downstream_task_ids == {
        "validate_session_output"
    }
    assert dag.get_task("summarize_results").upstream_task_ids == {
        "validate_python_output",
        "validate_java_output",
        "validate_session_output",
    }


def test_python_batch_has_no_jar_attachment(dag: DAG) -> None:
    task = dag.get_task("run_python_batch")
    body = task.build_body()

    assert task.jars == []
    assert "className" not in body
    assert body["file"].endswith("['python_abfss'] }}")


def test_java_batch_uses_main_jar_entrypoint(dag: DAG) -> None:
    body = dag.get_task("run_java_jar_batch").build_body()

    assert body["className"] == "com.microsoft.fabric.e2e.FabricLivyJarApp"
    assert body["file"].endswith("['jar_abfss'] }}")


def test_session_uses_static_executors_and_inline_code(dag: DAG) -> None:
    task = dag.get_task("run_livy_session")
    body = task.build_session_body()

    assert body["numExecutors"] == 2
    assert body["conf"] == {"spark.dynamicAllocation.enabled": "false"}
    assert "file" not in body
    assert "FABRIC_LIVY_SESSION_RESULT=" in task.code
    assert task.delete_session_on_finish is True


@pytest.mark.parametrize(
    "task_id",
    ["run_python_batch", "run_java_jar_batch"],
)
def test_batches_use_fixed_dynamic_allocation(dag: DAG, task_id: str) -> None:
    body = dag.get_task(task_id).build_body()

    assert body["numExecutors"] == 2
    assert body["conf"] == {
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.minExecutors": "2",
        "spark.dynamicAllocation.maxExecutors": "2",
        "spark.dynamicAllocation.initialExecutors": "2",
    }
