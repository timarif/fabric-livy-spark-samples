# The Journey: building & testing Fabric + Livy end-to-end

This is the findings log behind the samples — the things we discovered by
actually running everything against a live Microsoft Fabric Lakehouse. If you're
writing a blog post, this is the raw material.

## 1. Sessions vs batches

- **Session** (`POST /sessions`): interactive. You create it, wait for `idle`,
  then `POST /statements` with `{"code": ..., "kind": "pyspark"}` and poll the
  statement until `available`. Statement stdout is returned inline.
- **Batch** (`POST /batches`): a self-contained app. The body **requires**
  `file` (the application). It runs to completion; there are no statements.

Both accept the dedicated Spark resource fields from the Livy spec
(`numExecutors`, `executorCores`, `executorMemory`, `driverCores`,
`driverMemory`) plus `conf`, `jars`, `pyFiles`, `files`.

## 2. Executor configuration

We asked for `numExecutors=3, executorCores=4, executorMemory=8g`. The running
session reported:

```
spark.executor.instances = 1
spark.executor.cores     = 8
spark.executor.memory    = 56g
```

Two Fabric behaviors:

- **cores/memory are bound to the pool node size** — Fabric snaps them to the
  node size, so arbitrary values are ignored.
- **the executor count is capped by the capacity SKU** — asking for 3 gave 1,
  even under sustained parallel load, with driver + executor co-located on one
  node.

`spark.conf` echoes the *request*. To see reality, ask the cluster:

```python
infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
deployed = len(infos) - 1  # minus the driver
```

## 3. Batch paths must be absolute ABFSS

A relative `Files/livy/app.py` is rejected:

```
requirement failed: Path 'Files/livy/app.py' is not absolute
```

Use `abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files/...`.

## 4. Batch logs vanish after completion

`GET /batches/{id}/log` returns **404** once a batch finishes. Session statement
output is readable inline, but for batches you should **write results to a
Lakehouse file** if you need to see them.

## 5. Delivering libraries from the Lakehouse

- **Wheel via `pyFiles`** — upload the `.whl` to OneLake, list it in `pyFiles`.
  Spark adds it to `PYTHONPATH`; `import yourpkg` works. A wheel does not bring
  its dependencies, though.
- **Jar via `jars`** — two gotchas (below).

## 6. Jars: two hard-won requirements

1. **Java 11.** Fabric's Spark runtime is Java 11 (class file version 55). A jar
   built with Java 17 fails at load with:
   ```
   UnsupportedClassVersionError: ... class file version 61.0 ...
   this version of the Java Runtime only recognizes class file versions up to 55.0
   ```
   Fix: `javac --release 11`.

2. **Classloader.** `spark._jvm.com.example.MyClass` throws *"does not exist in
   the JVM"* because jars added via `jars`/`spark.jars` are not on the py4j
   gateway's classloader. Load them through the **thread context classloader**:
   ```python
   jvm = spark._jvm
   ccl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
   cls = jvm.java.lang.Class.forName("com.example.MyClass", True, ccl)
   gw = spark.sparkContext._gateway
   m = cls.getMethod("greet", gw.new_array(jvm.java.lang.Class, 0))
   print(m.invoke(None, gw.new_array(jvm.java.lang.Object, 0)))
   ```

3. **Not in a Python batch.** Attaching a jar to a Python `file` batch is
   rejected with `Spark_User_NonJvmUserApp_InvalidPyFiles`. Use a session for
   jars, or a JVM (Scala/Java) batch.

## 7. Airflow

The community `LivyOperator` wraps the batch API but assumes **integer** batch
ids and calls `int(id)`; Fabric returns **GUIDs**. It also doesn't handle Entra
ID auth. `FabricLivyOperator` fixes both by injecting a fresh bearer token and
polling the GUID batch directly (bypassing `super().execute()`, which also calls
`get_batch(id)["appId"]` → `int(id)`).

The Airflow HTTP connection's `host` must be the full Livy base URL; the hook
preserves it because it contains `://`.

## 8. Installing Python packages from a private index (bonus)

Unlike Java/Ivy, **pip honors URL-embedded credentials**. To install from a
private PyPI feed (e.g. JFrog Artifactory) across driver and executors, set the
index via environment variables in the Livy `conf`:

```json
"conf": {
  "spark.yarn.appMasterEnv.PIP_INDEX_URL": "https://user:token@host/artifactory/api/pypi/<repo>/simple",
  "spark.executorEnv.PIP_INDEX_URL":       "https://user:token@host/artifactory/api/pypi/<repo>/simple"
}
```

Then a plain `pip install <pkg>` (run from a statement, or on executors inside a
task) resolves from the private index — verified on Fabric across driver and
executors.

### Maven `--packages` from a private repo: harder

Spark resolves `spark.jars.packages` with **Ivy**, and Ivy's URL handler
**ignores credentials embedded in `spark.jars.repositories`** (Java's
`URLConnection` doesn't use URL userinfo for auth). Locally (Spark 3.5.3) the
options that work are:

- `spark.jars.ivySettings` pointing at an `ivysettings.xml` with a
  `<credentials>` block, or
- a `-javaagent` that installs a JVM default `Authenticator` before resolution,
  or
- pre-seeding `~/.m2` with an authenticated fetch (auth happens outside Ivy).

On Fabric, delivering the ivysettings/agent early enough for the package
resolver proved unreliable in our tests. The clean options there are: enable
**anonymous** repo read, use a **Fabric Environment**, or upload the jar and use
`spark.jars` (see scenario 5).
