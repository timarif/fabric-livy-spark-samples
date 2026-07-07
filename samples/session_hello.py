"""
Scenario 1 — Hello World via a Livy **session** (interactive).

Creates an interactive Spark session, submits jobs/hello_world.py as a statement,
prints the output, and deletes the session.

    python samples/session_hello.py
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json

import requests

from common.fabric_livy import auth_headers, build_session_body, load_config
from common.livy_poll import wait_for_state

HERE = os.path.dirname(os.path.abspath(__file__))
JOB = os.path.join(HERE, "..", "jobs", "hello_world.py")


def main() -> None:
    cfg = load_config()
    with open(JOB, encoding="utf-8") as fh:
        code = fh.read() + "\n\nmain()\n"

    body = build_session_body("session-hello")
    print("POST /sessions body:\n" + json.dumps(body, indent=2))
    sid = requests.post(cfg.sessions_url, headers=auth_headers(), json=body).json()["id"]
    print(f"session {sid}; waiting for idle...")
    wait_for_state(f"{cfg.sessions_url}/{sid}", {"idle"}, 600)

    try:
        su = f"{cfg.sessions_url}/{sid}/statements"
        st = requests.post(su, headers=auth_headers(),
                           json={"code": code, "kind": "pyspark"}).json()["id"]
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
