import os
import sys
import logging

os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = "sqlite://"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
logging.disable(logging.CRITICAL)

dags = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dags")
sys.path.insert(0, dags)

from airflow.models import DagBag

bag = DagBag(dag_folder=dags, include_examples=False)
print("import_errors:", bag.import_errors)
assert not bag.import_errors, "DAG import failed"
dag = bag.dags.get("fabric_livy_batch_deploy")
assert dag is not None, f"DAG not found; parsed {list(bag.dags)}"
task = dag.get_task("submit_fabric_batch")
sp = task.spark_params
print("operator:", type(task).__name__)
print("  file          =", sp["file"])
print("  py_files      =", sp["py_files"])
print("  num_executors =", sp["num_executors"])
print("VALIDATION OK")
