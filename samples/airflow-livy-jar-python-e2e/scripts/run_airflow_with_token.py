"""Run the Airflow DAG with process-only token-backed connections."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


def main() -> int:
    payload = json.load(sys.stdin)
    fabric_token = payload.pop("fabricAccessToken")
    storage_token = payload.pop("storageAccessToken")
    fabric_expiry = float(payload["fabricExpiresAt"])
    logical_date = payload["logicalDate"]

    root = Path(os.environ["FABRIC_LIVY_E2E_ROOT"])
    airflow_home = os.environ.get(
        "AIRFLOW_HOME",
        str(Path.home() / "livy-e2e-airflow"),
    )
    airflow_venv = Path(
        os.environ.get(
            "AIRFLOW_VENV",
            str(Path.home() / "livy-e2e-venv"),
        )
    )
    conn_id = os.environ.get("FABRIC_CONN_ID", "fabric_livy_e2e")

    connection = {
        "conn_type": "microsoft_fabric",
        "extra": {
            "auth_type": "token",
            "accessToken": fabric_token,
            "expiresAt": fabric_expiry,
            "expiryBufferSeconds": 120,
        },
    }
    env = os.environ.copy()
    env.update(
        {
            "AIRFLOW_HOME": airflow_home,
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__CORE__DAGS_FOLDER": str(root / "dags"),
            "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "False",
            f"AIRFLOW_CONN_{conn_id.upper()}": json.dumps(connection),
            "FABRIC_STORAGE_TOKEN": storage_token,
            "FABRIC_LIVY_E2E_CONN_TYPE_WORKAROUND": "1",
        }
    )

    command = [
        str(airflow_venv / "bin" / "airflow"),
        "dags",
        "test",
        "fabric_livy_jar_python_e2e",
        logical_date,
    ]
    return subprocess.run(command, env=env, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
