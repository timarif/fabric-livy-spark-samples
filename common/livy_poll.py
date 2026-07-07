"""Polling helpers shared by the session and batch samples."""

from __future__ import annotations

import json
import time

import requests

from common.fabric_livy import auth_headers

POLL_SECONDS = 5


def wait_for_state(url: str, target: set[str], timeout: int) -> dict:
    """Poll a Livy session/statement URL until it reaches one of ``target``."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        resp = requests.get(url, headers=auth_headers())
        resp.raise_for_status()
        payload = resp.json()
        state = payload.get("state")
        if state != last:
            print(f"  state = {state}")
            last = state
        if state in target:
            return payload
        if state in {"error", "dead", "killed", "cancelled"}:
            raise RuntimeError(f"Livy resource failed: {json.dumps(payload)[:800]}")
        time.sleep(POLL_SECONDS)
    raise TimeoutError(f"Timed out waiting for {target} at {url}")


def wait_for_batch(cfg, batch_id, timeout: int) -> dict:
    """Poll a Livy batch (GUID id on Fabric) until terminal.

    Fabric batch ids are GUIDs, and Fabric exposes a ``result`` field
    (Succeeded/Failed) in addition to the Livy ``state``.
    """
    url = f"{cfg.batches_url}/{batch_id}"
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        resp = requests.get(url, headers=auth_headers())
        resp.raise_for_status()
        payload = resp.json()
        state = payload.get("state")
        result = payload.get("result")
        key = (state, result)
        if key != last:
            print(f"  batch state = {state}  result = {result}")
            last = key
        if state in {"success", "dead", "killed", "error"}:
            return payload
        if result in {"Succeeded", "Failed", "Cancelled"} or payload.get("errorInfo"):
            return payload
        time.sleep(POLL_SECONDS)
    raise TimeoutError(f"Timed out waiting for batch {batch_id}")
