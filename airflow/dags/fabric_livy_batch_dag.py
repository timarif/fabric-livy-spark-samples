"""
Airflow DAG: deploy a Spark batch to Microsoft Fabric via the Livy API using
``FabricLivyOperator``. Mirrors samples/batch_wheel.py — it submits an app that
installs a wheel (pyFiles) delivered from OneLake.

Setup
-----
1. pip install apache-airflow-providers-apache-livy azure-identity

2. Create the Fabric Livy connection (HTTP) whose *host* is the Livy base URL:
     airflow connections add fabric_livy --conn-type http \
       --conn-host "https://api.fabric.microsoft.com/v1/workspaces/<WS>/lakehouses/<LH>/livyApi/versions/2023-12-01"

3. Give the worker credentials (service principal recommended):
     AZURE_CLIENT_ID / AZURE_TENANT_ID / AZURE_CLIENT_SECRET  (or `az login`)

4. Upload the app/wheel to the Lakehouse (samples/batch_wheel.py does this) and
   set these Airflow Variables to their abfss paths:
     fabric_app_file, fabric_wheel

Note: do NOT attach a jar to a Python `file` batch on Fabric — it is rejected
with Spark_User_NonJvmUserApp_InvalidPyFiles. Use a session for jars
(samples/session_jar.py).
"""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.models import Variable

from fabric_livy_operator import FabricLivyOperator

LIVY_CONN_ID = "fabric_livy"

APP = Variable.get("fabric_app_file", default_var="abfss://<WS>@onelake.dfs.fabric.microsoft.com/<LH>/Files/livy-samples/wheel_batch_app.py")
WHEEL = Variable.get("fabric_wheel", default_var="abfss://<WS>@onelake.dfs.fabric.microsoft.com/<LH>/Files/livy-samples/libs/fabric_hello-0.1.0-py3-none-any.whl")

with DAG(
    dag_id="fabric_livy_batch_deploy",
    description="Submit a Spark batch (wheel from OneLake) to Fabric via Livy",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["fabric", "livy", "spark", "batch"],
) as dag:

    FabricLivyOperator(
        task_id="submit_fabric_batch",
        livy_conn_id=LIVY_CONN_ID,
        # Livy batch fields (file is required; wheel via pyFiles).
        # NOTE: do NOT attach a jar to a Python `file` batch on Fabric
        # (Spark_User_NonJvmUserApp_InvalidPyFiles). Use a session for jars.
        file=APP,
        py_files=[WHEEL],
        name="airflow-fabric-batch-wheel",
        # Spark resource sizing (dedicated Livy fields):
        num_executors=1,
        executor_cores=8,
        executor_memory="56g",
        driver_cores=8,
        driver_memory="56g",
        conf={"spark.dynamicAllocation.enabled": "false"},
        poll_interval=15,
    )
