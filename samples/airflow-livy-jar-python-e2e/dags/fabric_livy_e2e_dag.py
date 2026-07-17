"""End-to-end Fabric Livy session, Python batch, and JVM JAR validation DAG."""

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
    MSFabricLivySessionOperator,
)


ROOT = Path(
    os.environ.get(
        "FABRIC_LIVY_E2E_ROOT",
        str(Path(__file__).resolve().parents[1]),
    )
)
sys.path.insert(0, str(ROOT / "scripts"))

from e2e_helpers import (  # noqa: E402
    stage_for_run,
    validate_output,
    validate_session_output,
)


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

SESSION_CODE = """
import json
from pyspark.sql import functions as F

row = (
    spark.range(0, 1000000, 1, 8)
    .agg(
        F.count("*").alias("record_count"),
        F.sum("id").alias("id_sum"),
    )
    .first()
)
result = {
    "app": "session",
    "status": "SUCCESS",
    "record_count": int(row["record_count"]),
    "id_sum": int(row["id_sum"]),
}
print("FABRIC_LIVY_SESSION_RESULT=" + json.dumps(result, sort_keys=True))
""".strip()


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


def validate_session_task(**context):
    output = context["ti"].xcom_pull(
        task_ids="run_livy_session",
        key="output",
    )
    return validate_session_output(output)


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
        "session": {
            "session_id": ti.xcom_pull(
                task_ids="run_livy_session",
                key="run_id",
            ),
            "state": ti.xcom_pull(
                task_ids="run_livy_session",
                key="run_status",
            ),
            "validation": ti.xcom_pull(task_ids="validate_session_output"),
        },
    }
    print("FABRIC_LIVY_E2E_RESULT=" + json.dumps(result, sort_keys=True))
    return result


with DAG(
    dag_id="fabric_livy_jar_python_e2e",
    description="Validates Fabric Livy session, Python, and Java main-JAR runs",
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

    run_livy_session = MSFabricLivySessionOperator(
        task_id="run_livy_session",
        fabric_conn_id=FABRIC_CONN_ID,
        workspace_id=WORKSPACE_ID,
        lakehouse_id=LAKEHOUSE_ID,
        code=SESSION_CODE,
        num_executors=2,
        conf={"spark.dynamicAllocation.enabled": "false"},
        name="fabric-livy-e2e-session",
        session_timeout=60 * 15,
        timeout=60 * 15,
        check_interval=15,
        delete_session_on_finish=True,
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
    validate_session_output_task = PythonOperator(
        task_id="validate_session_output",
        python_callable=validate_session_task,
    )
    summarize_results = PythonOperator(
        task_id="summarize_results",
        python_callable=summarize_task,
    )

    stage_artifacts >> [run_python_batch, run_java_jar_batch]
    run_python_batch >> validate_python_output
    run_java_jar_batch >> validate_java_output
    run_livy_session >> validate_session_output_task
    [
        validate_python_output,
        validate_java_output,
        validate_session_output_task,
    ] >> summarize_results
