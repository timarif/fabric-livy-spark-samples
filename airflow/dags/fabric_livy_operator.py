"""
FabricLivyOperator — submit Spark **batch** jobs to Microsoft Fabric via Livy.

A thin subclass of the community ``LivyOperator``
(apache-airflow-providers-apache-livy) that adapts it to Fabric:

  1. Injects a fresh Entra ID **bearer token** per run (tokens expire, so it is
     fetched at execute() time, not stored on the connection).
  2. Polls Fabric's **GUID** batch ids directly. The stock operator assumes
     integer Livy ids and calls int(id), which fails on Fabric GUIDs.

The Airflow HTTP connection's ``host`` must be the Fabric Livy base URL:

  https://api.fabric.microsoft.com/v1/workspaces/<WS>/lakehouses/<LH>/livyApi/versions/2023-12-01
"""

from __future__ import annotations

from typing import Any

from airflow.providers.apache.livy.operators.livy import LivyOperator

FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"


def get_fabric_bearer_token() -> str:
    """Entra ID token for Fabric.

    Order: FABRIC_ACCESS_TOKEN env var (pre-fetched), else DefaultAzureCredential
    (Azure CLI / managed identity / service principal).
    """
    import os

    pre = os.environ.get("FABRIC_ACCESS_TOKEN")
    if pre:
        return pre
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential().get_token(FABRIC_SCOPE).token


class FabricLivyOperator(LivyOperator):
    """LivyOperator that authenticates to Fabric and polls GUID batch ids."""

    _TERMINAL = {"success", "dead", "killed", "error"}
    _SUCCESS = {"success"}

    def __init__(self, *, extra_headers: dict[str, Any] | None = None,
                 poll_interval: int = 15, **kwargs) -> None:
        self._base_extra_headers = dict(extra_headers or {})
        self._fabric_poll_interval = poll_interval
        # Disable the stock integer-id polling; we poll the GUID ourselves.
        kwargs["polling_interval"] = 0
        super().__init__(extra_headers=self._base_extra_headers, **kwargs)

    def execute(self, context) -> Any:
        import time

        import requests

        token = get_fabric_bearer_token()
        headers = dict(self._base_extra_headers)
        headers["Authorization"] = f"Bearer {token}"
        # LivyOperator builds its LivyHook from self._extra_headers (underscore).
        self._extra_headers = headers

        # Submit directly via the hook (returns Fabric's GUID batch id). We do
        # NOT call super().execute(): it runs get_batch(id)["appId"] -> int(id),
        # which breaks on GUIDs.
        batch_id = self.hook.post_batch(**self.spark_params)
        self._batch_id = batch_id
        self.log.info("Fabric batch id (GUID): %s", batch_id)

        status_url = f"{self.hook.base_url}/batches/{batch_id}"
        payload: dict = {}
        while True:
            resp = requests.get(status_url, headers=headers)
            resp.raise_for_status()
            payload = resp.json()
            state = payload.get("state")
            result = payload.get("result")
            self.log.info("Fabric batch %s state=%s result=%s", batch_id, state, result)
            if state in self._TERMINAL or result in {"Succeeded", "Failed", "Cancelled"}:
                break
            time.sleep(self._fabric_poll_interval)

        if context.get("ti") is not None and payload.get("appId"):
            context["ti"].xcom_push(key="app_id", value=payload["appId"])

        if state in self._SUCCESS or result == "Succeeded":
            self.log.info("Fabric batch %s completed successfully.", batch_id)
            return batch_id

        from airflow.exceptions import AirflowException

        raise AirflowException(
            f"Fabric batch {batch_id} failed (state={state}, result={result}). "
            f"errorInfo={payload.get('errorInfo')}"
        )
