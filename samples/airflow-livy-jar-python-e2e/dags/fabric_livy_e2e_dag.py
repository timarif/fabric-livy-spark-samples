"""End-to-end Python and JVM JAR Fabric Livy batch validation DAG."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.fabric.hooks.connection import rest_connection
from airflow.providers.microsoft.fabric.operators.run_item import (
    MSFabricLivyBatchOperator,
)


ROOT = Path(
    os.environ.get(
        "FABRIC_LIVY_E2E_ROOT",
        str(Path(__file__).resolve().parents[1]),
    )
)
sys.path.insert(0, str(ROOT / "scripts"))

from e2e_helpers import stage_for_run, validate_output  # noqa: E402


def configured(name: str) -> str:
    return os.environ.get(name, f"__MISSING_{name}__")


ENVIRONMENT = configured("FABRIC_ENVIRONMENT")
WORKSPACE_ID = configured("FABRIC_WORKSPACE_ID")
LAKEHOUSE_ID = configured("FABRIC_LAKEHOUSE_ID")
FABRIC_CONN_ID = os.environ.get("FABRIC_CONN_ID", "fabric_livy_e2e")

# Airflow can normalize the provider's hyphenated connection type when loading
# a process-local connection. This workaround is limited to this E2E harness.
if os.environ.get("FABRIC_LIVY_E2E_CONN_TYPE_WORKAROUND", "1") == "1":
    rest_connection.MSFabricRestConnection.conn_type = "microsoft_fabric"

DYNAMIC_ALLOCATION = {
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "2",
    "spark.dynamicAllocation.maxExecutors": "2",
    "spark.dynamicAllocation.initialExecutors": "2",
}


def stage_task(**context):
    return stage_for_run(
        run_id=context["run_id"],
        workspace_id=WORKSPACE_ID,
        lakehouse_id=LAKEHOUSE_ID,
        environment=ENVIRONMENT,
        root=str(ROOT),
    )


def validate_task(kind: str, **context):
    stage_info = context["ti"].xcom_pull(task_ids="stage_artifacts")
    return validate_output(
        kind=kind,
        stage_info=stage_info,
        workspace_id=WORKSPACE_ID,
        lakehouse_id=LAKEHOUSE_ID,
    )


def summarize_task(**context):
    ti = context["ti"]
    stage_info = ti.xcom_pull(task_ids="stage_artifacts")
    result = {
        "run_key": stage_info["run_key"],
        "relative_root": stage_info["relative_root"],
        "python": {
            "batch_id": ti.xcom_pull(task_ids="run_python_batch", key="run_id"),
            "state": ti.xcom_pull(
                task_ids="run_python_batch",
                key="run_status",
            ),
            "validation": ti.xcom_pull(task_ids="validate_python_output"),
        },
        "java": {
            "batch_id": ti.xcom_pull(task_ids="run_java_jar_batch", key="run_id"),
            "state": ti.xcom_pull(
                task_ids="run_java_jar_batch",
                key="run_status",
            ),
            "validation": ti.xcom_pull(task_ids="validate_java_output"),
        },
    }
    print("FABRIC_LIVY_E2E_RESULT=" + json.dumps(result, sort_keys=True))
    return result


with DAG(
    dag_id="fabric_livy_jar_python_e2e",
    description="Stages and validates Python and Java main-JAR Fabric Livy batches",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    render_template_as_native_obj=True,
    tags=["fabric", "livy", "e2e", ENVIRONMENT],
) as dag:
    stage_artifacts = PythonOperator(
        task_id="stage_artifacts",
        python_callable=stage_task,
    )

    run_python_batch = MSFabricLivyBatchOperator(
        task_id="run_python_batch",
        fabric_conn_id=FABRIC_CONN_ID,
        workspace_id=WORKSPACE_ID,
        lakehouse_id=LAKEHOUSE_ID,
        file="{{ ti.xcom_pull(task_ids='stage_artifacts')['python_abfss'] }}",
        args=[
            "{{ ti.xcom_pull(task_ids='stage_artifacts')['python_output_abfss'] }}"
        ],
        jars=[],
        num_executors=2,
        conf=DYNAMIC_ALLOCATION,
        name="fabric-livy-e2e-python",
        timeout=60 * 30,
        check_interval=15,
        deferrable=False,
    )

    run_java_jar_batch = MSFabricLivyBatchOperator(
        task_id="run_java_jar_batch",
        fabric_conn_id=FABRIC_CONN_ID,
        workspace_id=WORKSPACE_ID,
        lakehouse_id=LAKEHOUSE_ID,
        file="{{ ti.xcom_pull(task_ids='stage_artifacts')['jar_abfss'] }}",
        class_name="com.microsoft.fabric.e2e.FabricLivyJarApp",
        args=[
            "{{ ti.xcom_pull(task_ids='stage_artifacts')['java_output_abfss'] }}"
        ],
        num_executors=2,
        conf=DYNAMIC_ALLOCATION,
        name="fabric-livy-e2e-java",
        timeout=60 * 30,
        check_interval=15,
        deferrable=False,
    )

    validate_python_output = PythonOperator(
        task_id="validate_python_output",
        python_callable=validate_task,
        op_kwargs={"kind": "python"},
    )
    validate_java_output = PythonOperator(
        task_id="validate_java_output",
        python_callable=validate_task,
        op_kwargs={"kind": "java"},
    )
    summarize_results = PythonOperator(
        task_id="summarize_results",
        python_callable=summarize_task,
    )

    stage_artifacts >> [run_python_batch, run_java_jar_batch]
    run_python_batch >> validate_python_output
    run_java_jar_batch >> validate_java_output
    [validate_python_output, validate_java_output] >> summarize_results
