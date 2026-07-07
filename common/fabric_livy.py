"""
Shared helpers for talking to the Microsoft Fabric Livy API.

Everything is read from environment variables so no secrets live in source.
See ``.env.example``.

Authentication uses the Azure CLI credential by default (``az login``). You can
also supply a pre-fetched token via ``FABRIC_ACCESS_TOKEN`` (and
``FABRIC_STORAGE_TOKEN`` for OneLake uploads).

Livy REST reference: https://livy.apache.org/docs/latest/rest-api.html

Key point this repo demonstrates: the Livy **batch** body differs from the
**session** body.

  POST /sessions  -> interactive; you later POST code to /statements.
                     No ``file`` field. Optional ``kind``.
  POST /batches   -> runs a self-contained application to completion.
                     ``file`` is REQUIRED (the application, an absolute path).

Both bodies share the *dedicated Spark resource fields* from the Livy spec:
``numExecutors``, ``executorCores``, ``executorMemory``, ``driverCores``,
``driverMemory``, plus ``conf``, ``jars``, ``pyFiles``, ``files``, ``archives``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

# OAuth scopes.
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"

# Livy API version exposed by Fabric.
LIVY_API_VERSION = "2023-12-01"


@dataclass(frozen=True)
class FabricConfig:
    workspace_id: str
    lakehouse_id: str

    @property
    def livy_base_url(self) -> str:
        return (
            "https://api.fabric.microsoft.com/v1"
            f"/workspaces/{self.workspace_id}"
            f"/lakehouses/{self.lakehouse_id}"
            f"/livyApi/versions/{LIVY_API_VERSION}"
        )

    @property
    def sessions_url(self) -> str:
        return f"{self.livy_base_url}/sessions"

    @property
    def batches_url(self) -> str:
        return f"{self.livy_base_url}/batches"

    def abfss_path(self, relative_path: str) -> str:
        """Absolute ABFSS OneLake path for a file inside this Lakehouse.

        Livy batch jobs require an absolute path; a relative Lakehouse path such
        as "Files/livy/app.py" is rejected with 'is not absolute'.
        """
        relative_path = relative_path.lstrip("/")
        return (
            f"abfss://{self.workspace_id}@onelake.dfs.fabric.microsoft.com"
            f"/{self.lakehouse_id}/{relative_path}"
        )


def load_config() -> FabricConfig:
    workspace_id = os.environ.get("FABRIC_WORKSPACE_ID")
    lakehouse_id = os.environ.get("FABRIC_LAKEHOUSE_ID")
    missing = [
        n for n, v in (("FABRIC_WORKSPACE_ID", workspace_id),
                       ("FABRIC_LAKEHOUSE_ID", lakehouse_id)) if not v
    ]
    if missing:
        raise SystemExit(
            "Missing env var(s): " + ", ".join(missing) + " (see .env.example)."
        )
    return FabricConfig(workspace_id=workspace_id, lakehouse_id=lakehouse_id)


# ---------------------------------------------------------------------------
# Authentication
# ---------------------------------------------------------------------------
def _credential():
    from azure.identity import AzureCliCredential, DefaultAzureCredential

    if os.environ.get("FABRIC_USE_DEFAULT_CREDENTIAL") == "1":
        return DefaultAzureCredential()
    return AzureCliCredential(process_timeout=60)


def get_bearer_token() -> str:
    pre = os.environ.get("FABRIC_ACCESS_TOKEN")
    if pre:
        return pre
    return _credential().get_token(FABRIC_SCOPE).token


def get_storage_token() -> str:
    pre = os.environ.get("FABRIC_STORAGE_TOKEN")
    if pre:
        return pre
    return _credential().get_token(STORAGE_SCOPE).token


def auth_headers() -> dict:
    return {
        "Authorization": f"Bearer {get_bearer_token()}",
        "Content-Type": "application/json",
    }


# ---------------------------------------------------------------------------
# Spark resource configuration (Livy REST dedicated fields)
# ---------------------------------------------------------------------------
# Fabric NOTE: executorCores / executorMemory are bound to the pool node size;
# arbitrary values are snapped to the node size. numExecutors must fit within
# the pool's max node count. dynamicAllocation.enabled is honored via conf.
SPARK_RESOURCES: dict = {
    "numExecutors": int(os.environ.get("FABRIC_EXECUTOR_INSTANCES", "1")),
    "executorCores": 8,
    "executorMemory": "56g",
    "driverCores": 8,
    "driverMemory": "56g",
}

SPARK_CONF: dict = {
    "spark.dynamicAllocation.enabled": "false",
}


def _base_body(**overrides) -> dict:
    body: dict = dict(SPARK_RESOURCES)
    instances = os.environ.get("FABRIC_EXECUTOR_INSTANCES")
    if instances:
        body["numExecutors"] = int(instances)
    body["conf"] = dict(SPARK_CONF)
    body.update(overrides)
    return body


def build_session_body(name: str, **overrides) -> dict:
    """Body for POST /sessions (interactive). No ``file`` field."""
    return _base_body(name=name, **overrides)


def build_batch_body(name: str, file: str, **overrides) -> dict:
    """Body for POST /batches. ``file`` (absolute app path) is REQUIRED.

    Per the Livy REST spec, batches run a self-contained application referenced
    by ``file`` and never accept interactive statements.
    """
    if not file:
        raise ValueError("Livy batch requires 'file' (absolute application path)")
    return _base_body(name=name, file=file, **overrides)


# ---------------------------------------------------------------------------
# OneLake upload (deliver wheels/jars/apps to the Lakehouse)
# ---------------------------------------------------------------------------
def upload_to_onelake(cfg: FabricConfig, local_path: str, lakehouse_rel_path: str) -> str:
    """Upload a local file to the Lakehouse via the OneLake DFS REST API.

    Returns the absolute ABFSS path (usable as a Livy file/pyFiles/jars entry).
    """
    import requests

    rel = lakehouse_rel_path.lstrip("/")
    base = (
        "https://onelake.dfs.fabric.microsoft.com"
        f"/{cfg.workspace_id}/{cfg.lakehouse_id}/{rel}"
    )
    hdr = {"Authorization": f"Bearer {get_storage_token()}"}
    with open(local_path, "rb") as fh:
        data = fh.read()
    requests.put(f"{base}?resource=file", headers=hdr).raise_for_status()
    ahdr = dict(hdr); ahdr["Content-Type"] = "application/octet-stream"
    requests.patch(f"{base}?action=append&position=0", headers=ahdr, data=data).raise_for_status()
    requests.patch(f"{base}?action=flush&position={len(data)}", headers=hdr).raise_for_status()
    return cfg.abfss_path(rel)
