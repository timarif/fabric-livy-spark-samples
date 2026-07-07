"""
Scenario 4 — Livy **batch** that installs a WHEEL from the Lakehouse via ``pyFiles``.

Shows the correct **batch** body (Livy REST spec): ``file`` (required, the app)
plus ``pyFiles`` for the wheel. The app imports ``fabric_hello`` from the wheel.

    python samples/batch_wheel.py

Note: on Fabric you cannot attach a JAR to a Python ``file`` batch (it is
rejected with Spark_User_NonJvmUserApp_InvalidPyFiles). Use a **session** for
jars — see samples/session_jar.py.
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json

import requests

from common.fabric_livy import auth_headers, build_batch_body, load_config, upload_to_onelake
from common.livy_poll import wait_for_batch

HERE = os.path.dirname(os.path.abspath(__file__))
APP = os.path.join(HERE, "..", "jobs", "wheel_batch_app.py")
WHEEL = os.path.join(HERE, "..", "artifacts", "wheels", "fabric_hello-0.1.0-py3-none-any.whl")

APP_REL = "Files/livy-samples/wheel_batch_app.py"
WHEEL_REL = "Files/livy-samples/libs/fabric_hello-0.1.0-py3-none-any.whl"


def main() -> None:
    cfg = load_config()

    print("Uploading app and wheel to the Lakehouse...")
    app_abfss = upload_to_onelake(cfg, os.path.abspath(APP), APP_REL)
    wheel_abfss = upload_to_onelake(cfg, os.path.abspath(WHEEL), WHEEL_REL)
    print("  app:  ", app_abfss)
    print("  wheel:", wheel_abfss)

    body = build_batch_body("batch-wheel", file=app_abfss, pyFiles=[wheel_abfss])
    print("POST /batches body:\n" + json.dumps(body, indent=2))

    batch_id = requests.post(cfg.batches_url, headers=auth_headers(), json=body).json()["id"]
    print(f"batch {batch_id}; polling...")
    result = wait_for_batch(cfg, batch_id, 1200)

    state, res = result.get("state"), result.get("result")
    if result.get("errorInfo"):
        print("errorInfo:", json.dumps(result["errorInfo"], indent=2))
    if state == "success" or res == "Succeeded":
        print("\nBatch completed successfully (wheel installed via pyFiles).")
    else:
        raise SystemExit(f"Batch failed (state={state}, result={res}).")


if __name__ == "__main__":
    main()
