# Running Spark on Microsoft Fabric with the Livy API

A hands-on, **tested** set of samples for submitting Apache Spark work to
**Microsoft Fabric** through the **Livy REST API** — from Python and from Apache
Airflow. Every sample in this repo has been run end-to-end against a real Fabric
Lakehouse.

You'll learn how to:

- Submit Spark **interactively** (Livy *sessions*) and as **jobs** (Livy *batches*)
- Change the **Spark executor configuration** through the Livy body
- **Install libraries from the Lakehouse**: a Python **wheel** (`pyFiles`) and a
  Java **jar** (`jars`)
- Orchestrate a Fabric batch from **Airflow** with a small custom operator
- Avoid the sharp edges that cost us hours (they're all documented below)

> The Fabric Livy endpoint is exposed per-Lakehouse and lets you submit Spark
> from anywhere — your laptop, CI, or an orchestrator — using an Entra ID token.
> No notebook required.

---

## Repository layout

```
fabric-livy-spark-samples/
├── common/
│   ├── fabric_livy.py      # config, auth, OneLake upload, session/batch body builders
│   ├── livy_poll.py        # state polling for sessions, statements and batches
│   └── java_interop.py     # call a jar's Java static method from PySpark
├── jobs/
│   ├── hello_world.py      # the Spark job (session statement or batch app)
│   └── wheel_batch_app.py  # batch app that imports the wheel
├── samples/
│   ├── session_hello.py         # 1. Hello World via a Livy session
│   ├── batch_hello.py           # 2. Hello World via a Livy batch
│   ├── session_wheel_pyfiles.py # 3. install a WHEEL from the Lakehouse (pyFiles)
│   ├── batch_wheel.py           # 4. batch that installs a WHEEL (pyFiles)
│   ├── session_jar.py           # 5. load a JAR from the Lakehouse (jars)
│   └── airflow-livy-jar-python-e2e/
│       └── README.md            # 6. Airflow E2E: session + Python/JAR batches
├── airflow/
│   └── dags/
│       ├── fabric_livy_operator.py   # FabricLivyOperator (token + GUID polling)
│       └── fabric_livy_batch_dag.py  # DAG deploying a batch to Fabric
├── artifacts/
│   ├── wheels/fabric_hello-0.1.0-py3-none-any.whl   # prebuilt test wheel
│   ├── jars/fabric-hello-1.0.0.jar                  # prebuilt test jar (Java 11)
│   └── src/                                          # sources to rebuild both
└── docs/JOURNEY.md         # the full story / findings log
```

---

## Prerequisites

1. A Fabric workspace with a **Lakehouse** (the Livy endpoint is attached to it).
2. Python 3.9+ and `pip install -r requirements.txt`.
3. Permission to run Spark in the workspace.
4. Authenticate:
   ```bash
   az login --scope https://api.fabric.microsoft.com/.default
   ```
5. Configure your IDs:
   ```bash
   cp .env.example .env      # then edit, or export directly:
   export FABRIC_WORKSPACE_ID=<workspace-guid>
   export FABRIC_LAKEHOUSE_ID=<lakehouse-guid>
   ```
   Both GUIDs come from the Fabric portal URLs.

---

## The Livy endpoint

```
https://api.fabric.microsoft.com/v1/workspaces/{workspace}/lakehouses/{lakehouse}/livyApi/versions/2023-12-01
```

`POST /sessions` for interactive work, `POST /batches` for jobs.

### Session body vs batch body (they are different!)

Per the [Livy REST spec](https://livy.apache.org/docs/latest/rest-api.html) the
two bodies differ:

| Field | Session (`/sessions`) | Batch (`/batches`) |
|---|---|---|
| `file` | — (not used) | **required** — the application, absolute path |
| interactive `/statements` | yes | no |
| `numExecutors`, `executorCores`, `executorMemory`, `driverCores`, `driverMemory` | ✅ | ✅ |
| `conf`, `jars`, `pyFiles`, `files`, `archives` | ✅ | ✅ |

This repo builds them with dedicated helpers so the difference is explicit:
`build_session_body(...)` and `build_batch_body(name, file, ...)`.

> **Batch `file` must be an absolute ABFSS OneLake path**
> (`abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files/...`). A relative
> Lakehouse path is rejected with *"Path ... is not absolute"*.

---

## Scenarios

Run each from the repo root after `az login` and setting the two env vars.

### 1 & 2 — Hello World (session and batch)

```bash
python samples/session_hello.py     # interactive: create session -> statement -> output
python samples/batch_hello.py       # job: upload app -> POST /batches -> poll to Succeeded
```

Both print the **effective executor configuration** so you can see what Fabric
actually applied (see the note on executor sizing below).

### 3 & 4 — Install a WHEEL from the Lakehouse

```bash
python samples/session_wheel_pyfiles.py   # session, wheel via pyFiles
python samples/batch_wheel.py             # batch, wheel via pyFiles
```

The wheel (`fabric_hello`) is uploaded to OneLake and referenced through Livy's
`pyFiles`. Spark puts it on `PYTHONPATH`, so `import fabric_hello` just works.

> A wheel does **not** bundle its dependencies. For packages with transitive
> deps, upload every dependency wheel too, or use a **Fabric Environment**.

### 5 — Load a JAR from the Lakehouse

```bash
python samples/session_jar.py
```

The jar is delivered via Livy's `jars` field and its Java method is called from
PySpark. **Two Fabric-specific requirements** (both cost us real time):

1. **Compile the jar for Java 11** (Fabric's Spark runtime). A Java 17 jar fails
   with `UnsupportedClassVersionError: class file version 61.0 ... up to 55.0`.
   Build with `javac --release 11`.
2. `spark._jvm.<class>` does **not** see jars added via `jars`/`spark.jars`
   (they land on a separate classloader). Load the class through the **thread
   context classloader** and invoke reflectively — see `common/java_interop.py`.

> ⚠️ You **cannot** attach a jar to a *Python `file` batch* on Fabric — it is
> rejected with `Spark_User_NonJvmUserApp_InvalidPyFiles`. Use a **session** for
> jars (as scenario 5 does), or a JVM (Scala/Java) batch.

---

### 6 — Airflow E2E: session, Python, and Java JAR

[`samples/airflow-livy-jar-python-e2e/`](samples/airflow-livy-jar-python-e2e/)
contains a complete Airflow E2E harness using the Fabric provider's
`MSFabricLivySessionOperator` and `MSFabricLivyBatchOperator`. It runs inline
PySpark in an interactive session, builds a Java 11 executable JAR, stages both
batch applications in OneLake, and validates deterministic output from all
three workloads.

The sample includes its own README, PowerShell/WSL runner, OneLake staging
helpers, DAG, applications, and pytest suite.

---

## Orchestrating with Airflow

`airflow/dags/fabric_livy_operator.py` provides **`FabricLivyOperator`**, a thin
subclass of the community `LivyOperator` that adapts it to Fabric:

- injects a fresh **Entra ID bearer token** per run (tokens expire), and
- polls Fabric's **GUID** batch ids directly (the stock operator does `int(id)`,
  which fails on GUIDs).

```bash
pip install apache-airflow-providers-apache-livy azure-identity

airflow connections add fabric_livy --conn-type http \
  --conn-host "https://api.fabric.microsoft.com/v1/workspaces/<WS>/lakehouses/<LH>/livyApi/versions/2023-12-01"

# service principal for the worker (or `az login` where it runs):
export AZURE_CLIENT_ID=... AZURE_TENANT_ID=... AZURE_CLIENT_SECRET=...

airflow dags trigger fabric_livy_batch_deploy
```

The DAG mirrors `samples/batch_wheel.py` — it submits a batch that installs the
wheel from OneLake and polls it to `Succeeded`.

For an end-to-end example using the Fabric provider directly, including a JVM
main-JAR batch, see
[`samples/airflow-livy-jar-python-e2e/`](samples/airflow-livy-jar-python-e2e/).

> Airflow is not supported natively on Windows; run it on Linux/WSL2/containers.

---

## Authentication

Samples use the **Azure CLI credential** by default (`az login`). You can also:

- set `FABRIC_USE_DEFAULT_CREDENTIAL=1` to use `DefaultAzureCredential`
  (managed identity / service principal), or
- provide pre-fetched tokens: `FABRIC_ACCESS_TOKEN` (Fabric API) and
  `FABRIC_STORAGE_TOKEN` (OneLake uploads), e.g.
  ```bash
  export FABRIC_ACCESS_TOKEN=$(az account get-access-token \
    --resource https://api.fabric.microsoft.com --query accessToken -o tsv)
  ```

---

## Fabric gotchas we hit (so you don't have to)

| Symptom | Cause & fix |
|---|---|
| Requested `numExecutors=N`, got fewer | Fabric snaps `executorCores`/`executorMemory` to the **pool node size**, and the actual executor count is capped by the **capacity SKU**. `spark.conf` echoes the *request*; check reality with `statusTracker().getExecutorInfos()`. |
| Batch `file` rejected: *"is not absolute"* | Use an absolute `abfss://` OneLake path, not a relative `Files/...` path. |
| Batch driver logs return 404 after completion | Fabric doesn't retain batch stdout; write results to a Lakehouse file. Session statement output is readable inline. |
| Airflow batch fails: `int(...)` on the id | Fabric batch ids are **GUIDs**; use `FabricLivyOperator`, which polls the GUID. |
| Jar class: `UnsupportedClassVersionError 61.0 > 55.0` | Compile the jar for **Java 11** (`javac --release 11`). |
| `spark._jvm.<class>` → *does not exist in the JVM* | Load jar classes via the **context classloader** (`common/java_interop.py`). |
| Python batch + jar → `InvalidPyFiles` | Don't attach jars to a Python `file` batch; use a session for jars. |

See `docs/JOURNEY.md` for the full narrative.

---

## Rebuilding the test artifacts

**Wheel:**
```bash
cd artifacts/src/wheel && python -m build --wheel
# copy the result into the checked-in artifacts dir:
cp dist/fabric_hello-0.1.0-py3-none-any.whl ../../wheels/
```

**Jar (must target Java 11):**
```bash
cd artifacts/src/jar
javac --release 11 -d build com/fabrictest/FabricHello.java
cd build && jar cf ../fabric-hello-1.0.0.jar com
# copy the result into the checked-in artifacts dir:
cp ../fabric-hello-1.0.0.jar ../../../jars/
```

---

## License

MIT — see [LICENSE](LICENSE).
