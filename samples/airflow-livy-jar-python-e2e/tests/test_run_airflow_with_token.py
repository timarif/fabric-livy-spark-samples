from __future__ import annotations

import io
import json
from pathlib import Path
from types import SimpleNamespace

import run_airflow_with_token


def test_runner_builds_process_local_connections(
    tmp_path: Path,
    monkeypatch,
) -> None:
    captured: dict = {}
    payload = {
        "fabricAccessToken": "fabric-token",
        "fabricExpiresAt": 2_000_000_000,
        "storageAccessToken": "storage-token",
        "storageExpiresAt": 2_000_000_000,
        "logicalDate": "2026-07-17T20:09:56Z",
    }

    def fake_run(command, *, env, check):
        captured["command"] = command
        captured["env"] = env
        captured["check"] = check
        return SimpleNamespace(returncode=7)

    monkeypatch.setattr(
        run_airflow_with_token.sys,
        "stdin",
        io.StringIO(json.dumps(payload)),
    )
    monkeypatch.setattr(run_airflow_with_token.subprocess, "run", fake_run)
    monkeypatch.setenv("FABRIC_LIVY_E2E_ROOT", str(tmp_path))
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path / "airflow-home"))
    monkeypatch.setenv("AIRFLOW_VENV", str(tmp_path / "venv"))
    monkeypatch.setenv("FABRIC_CONN_ID", "fabric_livy_e2e")

    assert run_airflow_with_token.main() == 7

    assert captured["command"] == [
        str(tmp_path / "venv" / "bin" / "airflow"),
        "dags",
        "test",
        "fabric_livy_jar_python_e2e",
        payload["logicalDate"],
    ]
    assert captured["check"] is False
    connection = json.loads(
        captured["env"]["AIRFLOW_CONN_FABRIC_LIVY_E2E"]
    )
    assert connection == {
        "conn_type": "microsoft_fabric",
        "extra": {
            "auth_type": "token",
            "accessToken": "fabric-token",
            "expiresAt": 2_000_000_000.0,
            "expiryBufferSeconds": 120,
        },
    }
    assert captured["env"]["FABRIC_STORAGE_TOKEN"] == "storage-token"
    assert "fabric-token" not in " ".join(captured["command"])
    assert "storage-token" not in " ".join(captured["command"])
