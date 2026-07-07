"""
Scenario 2 — Hello World via a Livy **batch**.

Batches differ from sessions: the body requires an absolute ``file`` (the
application) and runs it to completion with no interactive statements. This
sample uploads jobs/hello_world.py to the Lakehouse, then submits the batch.

    python samples/batch_hello.py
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
JOB = os.path.join(HERE, "..", "jobs", "hello_world.py")
LAKEHOUSE_REL = "Files/livy-samples/hello_world.py"


def main() -> None:
    cfg = load_config()

    print(f"Uploading hello_world.py -> {LAKEHOUSE_REL}")
    app_abfss = upload_to_onelake(cfg, os.path.abspath(JOB), LAKEHOUSE_REL)
    print("  ", app_abfss)

    body = build_batch_body("batch-hello", file=app_abfss)
    print("POST /batches body:\n" + json.dumps(body, indent=2))

    batch_id = requests.post(cfg.batches_url, headers=auth_headers(), json=body).json()["id"]
    print(f"batch {batch_id}; polling...")
    result = wait_for_batch(cfg, batch_id, 1200)

    state, res = result.get("state"), result.get("result")
    if result.get("errorInfo"):
        print("errorInfo:", json.dumps(result["errorInfo"], indent=2))
    if state == "success" or res == "Succeeded":
        print("Batch completed successfully.")
    else:
        raise SystemExit(f"Batch failed (state={state}, result={res}).")


if __name__ == "__main__":
    main()
