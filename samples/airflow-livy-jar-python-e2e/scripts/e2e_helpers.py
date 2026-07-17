"""OneLake staging, validation, and cleanup helpers for the Livy E2E."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests


STORAGE_RESOURCE = "https://storage.azure.com"
EXPECTED_COUNT = 1_000_000
EXPECTED_SUM = 499_999_500_000
REQUEST_TIMEOUT = 120
SESSION_RESULT_PREFIX = "FABRIC_LIVY_SESSION_RESULT="


def require_value(value: str | None, name: str) -> str:
    if not value or value.startswith("__MISSING_"):
        raise RuntimeError(f"Required environment variable {name} is not set.")
    return value


def abfss_path(workspace_id: str, lakehouse_id: str, relative_path: str) -> str:
    relative_path = relative_path.lstrip("/")
    return (
        f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/"
        f"{lakehouse_id}/{relative_path}"
    )


def _mint_with_windows_az(resource: str) -> dict[str, Any]:
    az_command = os.environ.get("AZURE_CLI_PATH", "az")
    if os.name == "nt":
        command = [
            az_command,
            "account",
            "get-access-token",
            "--resource",
            resource,
            "--only-show-errors",
            "--output",
            "json",
        ]
    else:
        powershell_exe = Path(
            "/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe"
        )
        if not powershell_exe.exists():
            raise RuntimeError(
                "Windows PowerShell is unavailable from this WSL environment."
            )
        escaped_az = az_command.replace("'", "''")
        command_text = (
            f"$ErrorActionPreference = 'Stop'; & '{escaped_az}' account "
            f"get-access-token --resource '{resource}' --only-show-errors "
            "--output json; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }"
        )
        command = [
            str(powershell_exe),
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            command_text,
        ]

    completed = subprocess.run(
        command,
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    return json.loads(completed.stdout.strip())


def get_storage_token() -> str:
    supplied = os.environ.get("FABRIC_STORAGE_TOKEN")
    if supplied:
        return supplied
    payload = _mint_with_windows_az(STORAGE_RESOURCE)
    token = payload.get("accessToken") or payload.get("access_token")
    if not token:
        raise RuntimeError("Azure CLI returned no storage access token.")
    return str(token)


class OneLakeClient:
    def __init__(self, workspace_id: str, lakehouse_id: str, token: str | None = None):
        self.workspace_id = workspace_id
        self.lakehouse_id = lakehouse_id
        self.token = token or get_storage_token()
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {self.token}",
                "x-ms-version": "2023-11-03",
            }
        )

    def _path_url(self, relative_path: str) -> str:
        escaped = quote(relative_path.lstrip("/"), safe="/")
        return (
            "https://onelake.dfs.fabric.microsoft.com/"
            f"{self.workspace_id}/{self.lakehouse_id}/{escaped}"
        )

    def _filesystem_url(self) -> str:
        return f"https://onelake.dfs.fabric.microsoft.com/{self.workspace_id}"

    @staticmethod
    def _raise_unless(response: requests.Response, accepted: set[int]) -> None:
        if response.status_code not in accepted:
            detail = response.text[:500]
            raise RuntimeError(
                f"OneLake request failed: HTTP {response.status_code}: {detail}"
            )

    def ensure_directories(self, relative_file_path: str) -> None:
        parent = Path(relative_file_path.replace("\\", "/")).parent.as_posix()
        if parent in ("", "."):
            return
        current: list[str] = []
        for segment in parent.split("/"):
            current.append(segment)
            url = self._path_url("/".join(current))
            response = self.session.put(
                url,
                params={"resource": "directory"},
                timeout=REQUEST_TIMEOUT,
            )
            self._raise_unless(response, {200, 201, 409})

    def upload_file(self, local_path: Path, relative_path: str) -> str:
        self.ensure_directories(relative_path)
        data = local_path.read_bytes()
        url = self._path_url(relative_path)

        response = self.session.put(
            url,
            params={"resource": "file"},
            timeout=REQUEST_TIMEOUT,
        )
        self._raise_unless(response, {200, 201})

        response = self.session.patch(
            url,
            params={"action": "append", "position": "0"},
            headers={"Content-Type": "application/octet-stream"},
            data=data,
            timeout=REQUEST_TIMEOUT,
        )
        self._raise_unless(response, {200, 202})

        response = self.session.patch(
            url,
            params={"action": "flush", "position": str(len(data))},
            timeout=REQUEST_TIMEOUT,
        )
        self._raise_unless(response, {200})
        return abfss_path(self.workspace_id, self.lakehouse_id, relative_path)

    def list_paths(self, relative_directory: str) -> list[dict[str, Any]]:
        directory = f"{self.lakehouse_id}/{relative_directory.lstrip('/')}"
        paths: list[dict[str, Any]] = []
        continuation: str | None = None
        while True:
            params = {
                "resource": "filesystem",
                "directory": directory,
                "recursive": "true",
                "maxResults": "5000",
            }
            if continuation:
                params["continuation"] = continuation
            response = self.session.get(
                self._filesystem_url(),
                params=params,
                timeout=REQUEST_TIMEOUT,
            )
            self._raise_unless(response, {200})
            paths.extend(response.json().get("paths", []))
            continuation = response.headers.get("x-ms-continuation")
            if not continuation:
                return paths

    def read_file_by_full_name(self, full_name: str) -> bytes:
        escaped = quote(full_name.lstrip("/"), safe="/")
        url = f"https://onelake.dfs.fabric.microsoft.com/{self.workspace_id}/{escaped}"
        response = self.session.get(url, timeout=REQUEST_TIMEOUT)
        self._raise_unless(response, {200})
        return response.content

    def delete_tree(self, relative_path: str) -> bool:
        response = self.session.delete(
            self._path_url(relative_path),
            params={"recursive": "true"},
            timeout=REQUEST_TIMEOUT,
        )
        if response.status_code == 404:
            return False
        self._raise_unless(response, {200})
        return True


def run_key_from_id(run_id: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "-", run_id).strip("-").lower()
    digest = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:10]
    return f"{cleaned[:70]}-{digest}"


def validate_session_output(output: str) -> dict[str, Any]:
    for line in (output or "").splitlines():
        marker_index = line.find(SESSION_RESULT_PREFIX)
        if marker_index < 0:
            continue
        candidate = line[marker_index + len(SESSION_RESULT_PREFIX) :].strip()
        try:
            row, _end = json.JSONDecoder().raw_decode(candidate)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"Invalid session result JSON in output: {line}"
            ) from exc
        break
    else:
        raise RuntimeError(
            f"Session output did not contain {SESSION_RESULT_PREFIX!r}: {output!r}"
        )

    expected = {
        "app": "session",
        "status": "SUCCESS",
        "record_count": EXPECTED_COUNT,
        "id_sum": EXPECTED_SUM,
    }
    if row != expected:
        raise RuntimeError(f"Unexpected session result: {row}; expected {expected}")

    result = {
        "validated": True,
        "kind": "session",
        **row,
    }
    print(json.dumps(result, sort_keys=True))
    return result


def stage_for_run(
    *,
    run_id: str,
    workspace_id: str,
    lakehouse_id: str,
    environment: str,
    root: str,
) -> dict[str, str]:
    workspace_id = require_value(workspace_id, "FABRIC_WORKSPACE_ID")
    lakehouse_id = require_value(lakehouse_id, "FABRIC_LAKEHOUSE_ID")
    environment = require_value(environment, "FABRIC_ENVIRONMENT")
    root_path = Path(root)

    python_source = root_path / "apps" / "python" / "fabric_livy_python_app.py"
    jar_source = root_path / "dist" / "fabric-livy-e2e.jar"
    if not python_source.is_file():
        raise FileNotFoundError(python_source)
    if not jar_source.is_file():
        raise FileNotFoundError(
            f"{jar_source} is missing. Run scripts/build_jar.ps1 first."
        )

    run_key = run_key_from_id(run_id)
    relative_root = f"Files/livy-e2e/{environment}/{run_key}"
    python_relative = f"{relative_root}/apps/fabric_livy_python_app.py"
    jar_relative = f"{relative_root}/apps/fabric-livy-e2e.jar"
    python_output_relative = f"{relative_root}/outputs/python"
    java_output_relative = f"{relative_root}/outputs/java"

    client = OneLakeClient(workspace_id, lakehouse_id)
    result = {
        "run_key": run_key,
        "relative_root": relative_root,
        "python_abfss": client.upload_file(python_source, python_relative),
        "jar_abfss": client.upload_file(jar_source, jar_relative),
        "python_output_abfss": abfss_path(
            workspace_id,
            lakehouse_id,
            python_output_relative,
        ),
        "java_output_abfss": abfss_path(
            workspace_id,
            lakehouse_id,
            java_output_relative,
        ),
        "python_output_relative": python_output_relative,
        "java_output_relative": java_output_relative,
    }
    print(
        json.dumps(
            {
                "staged": True,
                "run_key": run_key,
                "relative_root": relative_root,
            },
            sort_keys=True,
        )
    )
    return result


def validate_output(
    *,
    kind: str,
    stage_info: dict[str, str],
    workspace_id: str,
    lakehouse_id: str,
    attempts: int = 12,
    delay_seconds: int = 5,
) -> dict[str, Any]:
    relative_key = f"{kind}_output_relative"
    relative_directory = stage_info[relative_key]
    client = OneLakeClient(workspace_id, lakehouse_id)
    last_paths: list[dict[str, Any]] = []

    for attempt in range(1, attempts + 1):
        try:
            last_paths = client.list_paths(relative_directory)
        except RuntimeError:
            last_paths = []
        part_files = [
            item["name"]
            for item in last_paths
            if not item.get("isDirectory")
            and Path(item["name"]).name.startswith("part-")
            and item["name"].endswith(".json")
        ]
        success_files = [
            item["name"]
            for item in last_paths
            if not item.get("isDirectory") and Path(item["name"]).name == "_SUCCESS"
        ]
        if part_files and success_files:
            break
        if attempt < attempts:
            time.sleep(delay_seconds)
    else:
        raise RuntimeError(
            f"Output not visible at {relative_directory}; paths={last_paths}"
        )

    if len(part_files) != 1:
        raise RuntimeError(f"Expected one JSON part file, found {part_files}")
    rows = [
        json.loads(line)
        for line in client.read_file_by_full_name(part_files[0])
        .decode("utf-8")
        .splitlines()
        if line.strip()
    ]
    if len(rows) != 1:
        raise RuntimeError(f"Expected one result row, found {rows}")

    row = rows[0]
    expected = {
        "app": kind,
        "status": "SUCCESS",
        "record_count": EXPECTED_COUNT,
        "id_sum": EXPECTED_SUM,
    }
    if row != expected:
        raise RuntimeError(f"Unexpected {kind} result: {row}; expected {expected}")

    result = {
        "validated": True,
        "kind": kind,
        "output_abfss": stage_info[f"{kind}_output_abfss"],
        **row,
    }
    print(json.dumps(result, sort_keys=True))
    return result
