"""
Scenario 5 — load a **JAR from the Lakehouse** in a Livy session and call its
Java class from PySpark.

Uploads artifacts/jars/fabric-hello-1.0.0.jar to OneLake, creates a session that
references it via the Livy ``jars`` field, then calls the static method
``com.fabrictest.FabricHello.greet()`` from PySpark.

Two Fabric-specific requirements (both learned the hard way — see README):
  * The jar must be compiled for **Java 11** (Fabric's Spark runtime). A Java 17
    jar throws UnsupportedClassVersionError.
  * ``spark._jvm.<class>`` does NOT see ``jars``; load via the thread **context
    classloader** and invoke reflectively (helper inlined in the statement).

    python samples/session_jar.py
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
JAR = os.path.join(HERE, "..", "artifacts", "jars", "fabric-hello-1.0.0.jar")
LAKEHOUSE_REL = "Files/livy-samples/libs/fabric-hello-1.0.0.jar"

# The statement runs on the cluster, so the context-classloader helper is inlined.
CODE = """
def call_java_static(spark, class_name, method_name):
    gw = spark.sparkContext._gateway
    jvm = spark._jvm
    ccl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    cls = jvm.java.lang.Class.forName(class_name, True, ccl)
    m = cls.getMethod(method_name, gw.new_array(jvm.java.lang.Class, 0))
    return m.invoke(None, gw.new_array(jvm.java.lang.Object, 0))

print("Calling com.fabrictest.FabricHello.greet() from the Lakehouse jar...")
print("JAR greet ->", call_java_static(spark, "com.fabrictest.FabricHello", "greet"))
print("SUCCESS: jar class loaded and invoked on Fabric.")
"""


def main() -> None:
    cfg = load_config()

    print(f"Uploading jar -> {LAKEHOUSE_REL}")
    jar_abfss = upload_to_onelake(cfg, os.path.abspath(JAR), LAKEHOUSE_REL)
    print("  ", jar_abfss)

    body = build_session_body("session-jar", jars=[jar_abfss])
    print("POST /sessions body:\n" + json.dumps(body, indent=2))
    sid = requests.post(cfg.sessions_url, headers=auth_headers(), json=body).json()["id"]
    print(f"session {sid}; waiting for idle...")
    wait_for_state(f"{cfg.sessions_url}/{sid}", {"idle"}, 600)

    try:
        su = f"{cfg.sessions_url}/{sid}/statements"
        st = requests.post(su, headers=auth_headers(),
                           json={"code": CODE, "kind": "pyspark"}).json()["id"]
        print(f"statement {st}; waiting...")
        res = wait_for_state(f"{su}/{st}", {"available"}, 300)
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
