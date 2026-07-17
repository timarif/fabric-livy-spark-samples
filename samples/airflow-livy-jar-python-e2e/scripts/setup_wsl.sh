#!/usr/bin/env bash
set -euo pipefail

AIRFLOW_VENV="${AIRFLOW_VENV:-$HOME/livy-e2e-venv}"
AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/livy-e2e-airflow}"
PROVIDER_REPO="${PROVIDER_REPO:?Set PROVIDER_REPO to the provider checkout WSL path}"
ROOT="${FABRIC_LIVY_E2E_ROOT:?Set FABRIC_LIVY_E2E_ROOT}"

test -d "$PROVIDER_REPO/src"
test -f "$ROOT/dags/fabric_livy_e2e_dag.py"

if [[ ! -x "$AIRFLOW_VENV/bin/python" ]]; then
  python3 -m venv "$AIRFLOW_VENV"
fi

export AIRFLOW_HOME
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/dags"

"$AIRFLOW_VENV/bin/pip" install --upgrade pip
"$AIRFLOW_VENV/bin/pip" install -e "$PROVIDER_REPO"
"$AIRFLOW_VENV/bin/pip" install -r "$ROOT/requirements-test.txt"
"$AIRFLOW_VENV/bin/airflow" db migrate

echo "WSL Airflow environment configured with the editable provider checkout."
