# Airflow E2E: Fabric Livy session, Python, and Java JAR

This sample runs three Microsoft Fabric Livy workloads from an Apache Airflow
DAG:

1. an interactive PySpark session with inline output;
2. a PySpark file batch; and
3. a Java 11 executable JAR batch using Livy's `className`.

The DAG stages both batch applications in OneLake, submits all three workloads
to a Lakehouse-scoped Livy endpoint, and validates their output. It uses
`MSFabricLivySessionOperator` and `MSFabricLivyBatchOperator` from
`apache-airflow-providers-microsoft-fabric`.

## What the sample proves

- Fabric and OneLake use separate Entra ID token scopes.
- Livy batch application paths must be absolute `abfss://` paths.
- A Python-file batch must not have a JAR attached.
- A JVM batch uses the JAR as `file` and supplies `className`.
- Fabric's Spark runtime requires Java 11-compatible classes.
- Fabric Livy batch IDs remain GUID strings.
- Interactive sessions return stdout through the operator's `output` XCom and
  are deleted after validation.
- Sessions honor the static `numExecutors` request.
- Fixed batch executor counts use dynamic allocation with
  `minExecutors=maxExecutors=initialExecutors`.
- Batch results are validated from Lakehouse files because completed batch
  driver logs are not retained.

## Output

Each workload calculates:

```text
count(range(0, 1000000)) = 1000000
sum(id) = 499999500000
```

The session prints a structured JSON marker inline. Each batch writes one JSON
row and a `_SUCCESS` marker:

```json
{
  "app": "session, python, or java",
  "status": "SUCCESS",
  "record_count": 1000000,
  "id_sum": 499999500000
}
```

Artifacts and results are stored under:

```text
Files/livy-e2e/<environment>/<unique-run-key>/
  apps/fabric_livy_python_app.py
  apps/fabric-livy-e2e.jar
  outputs/python/
  outputs/java/
```

## Prerequisites

- Windows PowerShell and WSL2 with a Linux Airflow virtual environment.
- Java 11 JDK commands (`javac`, `jar`, and `javap`) on Windows.
- Azure CLI authenticated with `az login`.
- A Fabric workspace and Lakehouse where you can run Spark.
- A local checkout of the Fabric Airflow provider containing
  `MSFabricLivyBatchOperator` and `MSFabricLivySessionOperator`.

Copy `config.example.env` values into your shell environment. In PowerShell:

```powershell
$env:FABRIC_ENVIRONMENT = "test"
$env:FABRIC_WORKSPACE_ID = "<workspace-guid>"
$env:FABRIC_LAKEHOUSE_ID = "<lakehouse-guid>"
$env:PROVIDER_REPO = "/mnt/c/path/to/airflow-providers-microsoft-fabric"
$env:AIRFLOW_VENV = "/home/<user>/livy-e2e-venv"
$env:AIRFLOW_HOME = "/home/<user>/livy-e2e-airflow"
```

`PROVIDER_REPO`, `AIRFLOW_VENV`, and `AIRFLOW_HOME` are WSL paths.

## Run the E2E

From this sample directory:

```powershell
.\scripts\run_live.ps1
```

The script:

1. builds the JAR with `javac --release 11`;
2. installs the editable provider and test requirements in the WSL Airflow
   environment;
3. runs the local pytest suite;
4. mints fresh Fabric and storage tokens;
5. runs the DAG with process-local token-backed connections; and
6. validates the session stdout and both Lakehouse outputs.

To skip repeated local tests:

```powershell
.\scripts\run_live.ps1 -SkipLocalValidation
```

The DAG defines the session and two batch workloads as independent branches.
Airflow's `dags test` command may execute those branches sequentially; a
scheduler with available worker slots can execute them concurrently.

## Local tests

Build the JAR first:

```powershell
.\scripts\build_jar.ps1
```

Then run:

```powershell
$root = (Get-Location).Path
$drive = $root.Substring(0, 1).ToLowerInvariant()
$wslRoot = "/mnt/$drive" + $root.Substring(2).Replace("\", "/")
wsl bash -lc "FABRIC_LIVY_E2E_ROOT='$wslRoot' '$env:AIRFLOW_VENV/bin/python' '$wslRoot/scripts/validate_local.py'"
```

The tests cover the generated artifacts, session and batch request bodies, DAG
structure, provider authentication contract, OneLake helpers, session stdout
parsing, staging/output validation, and process-local Airflow connection
handling. They do not call Fabric.

## Cleanup

The final task prints the `run_key`. To remove that run's files:

```powershell
$root = (Get-Location).Path
$drive = $root.Substring(0, 1).ToLowerInvariant()
$wslRoot = "/mnt/$drive" + $root.Substring(2).Replace("\", "/")
wsl bash -lc "export FABRIC_ENVIRONMENT='$env:FABRIC_ENVIRONMENT'; export FABRIC_WORKSPACE_ID='$env:FABRIC_WORKSPACE_ID'; export FABRIC_LAKEHOUSE_ID='$env:FABRIC_LAKEHOUSE_ID'; '$env:AIRFLOW_VENV/bin/python' '$wslRoot/scripts/cleanup_onelake.py' --run-key '<run-key>'"
```

Cleanup is idempotent; an already-missing path is treated as success.

## Layout

```text
airflow-livy-jar-python-e2e/
├── apps/
│   ├── java/src/com/microsoft/fabric/e2e/FabricLivyJarApp.java
│   └── python/fabric_livy_python_app.py
├── dags/fabric_livy_e2e_dag.py
├── scripts/
│   ├── build_jar.ps1
│   ├── cleanup_onelake.py
│   ├── e2e_helpers.py
│   ├── run_airflow_with_token.py
│   ├── run_live.ps1
│   ├── setup_wsl.sh
│   ├── stage_onelake.py
│   └── validate_local.py
└── tests/
```
