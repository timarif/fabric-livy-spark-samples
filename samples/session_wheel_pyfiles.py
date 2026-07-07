"""
Scenario 3 — install a Python **wheel from the Lakehouse** in a Livy session.

Uploads artifacts/wheels/fabric_hello-0.1.0-py3-none-any.whl to OneLake, creates
a session that references it via the Livy ``pyFiles`` field (Spark puts it on
PYTHONPATH), then imports it and runs its job.

    python samples/session_wheel_pyfiles.py
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json

import requests

from common.fabric_livy import auth_headers, build_session_body, load_config, upload_to_onelake
from common.livy_poll import wait_for_state

HERE = os.path.dirname(os.path.abspath(__file__))
WHEEL = os.path.join(HERE, "..", "artifacts", "wheels", "fabric_hello-0.1.0-py3-none-any.whl")
LAKEHOUSE_REL = "Files/livy-samples/libs/fabric_hello-0.1.0-py3-none-any.whl"

CODE = """
import fabric_hello
print("Imported fabric_hello", fabric_hello.__version__, "from", fabric_hello.__file__)
from fabric_hello import run
run()
"""


def main() -> None:
    cfg = load_config()

    print(f"Uploading wheel -> {LAKEHOUSE_REL}")
    wheel_abfss = upload_to_onelake(cfg, os.path.abspath(WHEEL), LAKEHOUSE_REL)
    print("  ", wheel_abfss)

    body = build_session_body("session-wheel", pyFiles=[wheel_abfss])
    print("POST /sessions body:\n" + json.dumps(body, indent=2))
    sid = requests.post(cfg.sessions_url, headers=auth_headers(), json=body).json()["id"]
    print(f"session {sid}; waiting for idle...")
    wait_for_state(f"{cfg.sessions_url}/{sid}", {"idle"}, 600)

    try:
        su = f"{cfg.sessions_url}/{sid}/statements"
        st = requests.post(su, headers=auth_headers(),
                           json={"code": CODE, "kind": "pyspark"}).json()["id"]
        print(f"statement {st}; waiting...")
        res = wait_for_state(f"{su}/{st}", {"available"}, 600)
        out = res.get("output", {})
        if out.get("status") == "ok":
            print("\n----- output -----")
            print(out.get("data", {}).get("text/plain", ""))
        else:
            raise RuntimeError(f"{out.get('ename')}: {out.get('evalue')}")
    finally:
        requests.delete(f"{cfg.sessions_url}/{sid}", headers=auth_headers())
        print("session deleted")


if __name__ == "__main__":
    main()
