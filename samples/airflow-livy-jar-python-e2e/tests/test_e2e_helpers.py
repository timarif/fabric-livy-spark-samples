from __future__ import annotations

import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

import e2e_helpers


class FakeResponse:
    def __init__(
        self,
        status_code: int,
        *,
        payload: dict | None = None,
        content: bytes = b"",
        text: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._payload = payload or {}
        self.content = content
        self.text = text
        self.headers = headers or {}

    def json(self) -> dict:
        return self._payload


def make_client(monkeypatch: pytest.MonkeyPatch):
    session = Mock()
    session.headers = {}
    monkeypatch.setattr(e2e_helpers.requests, "Session", lambda: session)
    client = e2e_helpers.OneLakeClient(
        "workspace-id",
        "lakehouse-id",
        token="storage-token",
    )
    return client, session


@pytest.mark.parametrize("value", [None, "", "__MISSING_WORKSPACE__"])
def test_require_value_rejects_missing_values(value: str | None) -> None:
    with pytest.raises(RuntimeError, match="FABRIC_WORKSPACE_ID"):
        e2e_helpers.require_value(value, "FABRIC_WORKSPACE_ID")


def test_abfss_path_normalizes_leading_slash() -> None:
    assert e2e_helpers.abfss_path("ws", "lh", "/Files/app.py") == (
        "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/app.py"
    )


def test_run_key_is_sanitized_bounded_and_deterministic() -> None:
    run_id = "manual__2026-07-17T20:09:56+00:00/" + ("x" * 100)
    result = e2e_helpers.run_key_from_id(run_id)

    assert result == e2e_helpers.run_key_from_id(run_id)
    assert len(result) <= 81
    assert result.endswith(hashlib.sha256(run_id.encode()).hexdigest()[:10])
    assert all(character.isalnum() or character in "_-" for character in result)


def test_validate_session_output_extracts_marker_from_stdout() -> None:
    output = "\n".join(
        [
            "starting session calculation",
            (
                'FABRIC_LIVY_SESSION_RESULT={"app": "session", '
                '"id_sum": 499999500000, "record_count": 1000000, '
                '"status": "SUCCESS"}'
            ),
            "None",
        ]
    )

    result = e2e_helpers.validate_session_output(output)

    assert result["validated"] is True
    assert result["kind"] == "session"
    assert result["record_count"] == e2e_helpers.EXPECTED_COUNT


def test_validate_session_output_rejects_missing_marker() -> None:
    with pytest.raises(RuntimeError, match="did not contain"):
        e2e_helpers.validate_session_output("no structured result")


def test_validate_session_output_rejects_wrong_values() -> None:
    output = (
        'FABRIC_LIVY_SESSION_RESULT={"app": "session", "status": "SUCCESS", '
        '"record_count": 1, "id_sum": 0}'
    )

    with pytest.raises(RuntimeError, match="Unexpected session result"):
        e2e_helpers.validate_session_output(output)


def test_onelake_client_sets_authentication_and_encodes_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, session = make_client(monkeypatch)

    assert session.headers["Authorization"] == "Bearer storage-token"
    assert session.headers["x-ms-version"] == "2023-11-03"
    assert client._path_url("Files/a b/result#1.json").endswith(
        "/lakehouse-id/Files/a%20b/result%231.json"
    )


def test_list_paths_follows_continuation_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, session = make_client(monkeypatch)
    session.get.side_effect = [
        FakeResponse(
            200,
            payload={"paths": [{"name": "first"}]},
            headers={"x-ms-continuation": "next-page"},
        ),
        FakeResponse(200, payload={"paths": [{"name": "second"}]}),
    ]

    paths = client.list_paths("Files/output")

    assert paths == [{"name": "first"}, {"name": "second"}]
    assert session.get.call_args_list[1].kwargs["params"]["continuation"] == (
        "next-page"
    )


def test_delete_tree_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    client, session = make_client(monkeypatch)
    session.delete.side_effect = [FakeResponse(404), FakeResponse(200)]

    assert client.delete_tree("Files/missing") is False
    assert client.delete_tree("Files/existing") is True


def test_stage_for_run_uploads_both_applications(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    python_path = tmp_path / "apps" / "python" / "fabric_livy_python_app.py"
    jar_path = tmp_path / "dist" / "fabric-livy-e2e.jar"
    python_path.parent.mkdir(parents=True)
    jar_path.parent.mkdir(parents=True)
    python_path.write_text("print('test')\n", encoding="utf-8")
    jar_path.write_bytes(b"jar")
    uploads: list[tuple[Path, str]] = []

    class FakeClient:
        def __init__(self, workspace_id: str, lakehouse_id: str) -> None:
            self.workspace_id = workspace_id
            self.lakehouse_id = lakehouse_id

        def upload_file(self, local_path: Path, relative_path: str) -> str:
            uploads.append((local_path, relative_path))
            return e2e_helpers.abfss_path(
                self.workspace_id,
                self.lakehouse_id,
                relative_path,
            )

    monkeypatch.setattr(e2e_helpers, "OneLakeClient", FakeClient)

    result = e2e_helpers.stage_for_run(
        run_id="manual/run 1",
        workspace_id="ws",
        lakehouse_id="lh",
        environment="test",
        root=str(tmp_path),
    )

    assert result["relative_root"].startswith("Files/livy-e2e/test/manual-run-1-")
    assert [relative for _local, relative in uploads] == [
        f"{result['relative_root']}/apps/fabric_livy_python_app.py",
        f"{result['relative_root']}/apps/fabric-livy-e2e.jar",
    ]
    assert result["python_output_abfss"].endswith("/outputs/python")
    assert result["java_output_abfss"].endswith("/outputs/java")


def test_stage_for_run_requires_built_jar(tmp_path: Path) -> None:
    python_path = tmp_path / "apps" / "python" / "fabric_livy_python_app.py"
    python_path.parent.mkdir(parents=True)
    python_path.write_text("print('test')\n", encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="build_jar.ps1"):
        e2e_helpers.stage_for_run(
            run_id="manual-run",
            workspace_id="ws",
            lakehouse_id="lh",
            environment="test",
            root=str(tmp_path),
        )


def test_validate_output_retries_and_validates_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    expected_row = {
        "app": "python",
        "status": "SUCCESS",
        "record_count": e2e_helpers.EXPECTED_COUNT,
        "id_sum": e2e_helpers.EXPECTED_SUM,
    }
    list_results = [
        [],
        [
            {"name": "lh/Files/output/part-00000.json", "isDirectory": False},
            {"name": "lh/Files/output/_SUCCESS", "isDirectory": False},
        ],
    ]
    sleeps: list[int] = []

    class FakeClient:
        def __init__(self, _workspace_id: str, _lakehouse_id: str) -> None:
            pass

        def list_paths(self, _relative_directory: str):
            return list_results.pop(0)

        def read_file_by_full_name(self, _full_name: str) -> bytes:
            return (json.dumps(expected_row) + "\n").encode()

    monkeypatch.setattr(e2e_helpers, "OneLakeClient", FakeClient)
    monkeypatch.setattr(e2e_helpers.time, "sleep", sleeps.append)

    result = e2e_helpers.validate_output(
        kind="python",
        stage_info={
            "python_output_relative": "Files/output",
            "python_output_abfss": "abfss://ws@onelake/lh/Files/output",
        },
        workspace_id="ws",
        lakehouse_id="lh",
        attempts=2,
        delay_seconds=3,
    )

    assert result["validated"] is True
    assert result["record_count"] == e2e_helpers.EXPECTED_COUNT
    assert sleeps == [3]


def test_validate_output_rejects_unexpected_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeClient:
        def __init__(self, _workspace_id: str, _lakehouse_id: str) -> None:
            pass

        def list_paths(self, _relative_directory: str):
            return [
                {"name": "lh/Files/output/part-00000.json", "isDirectory": False},
                {"name": "lh/Files/output/_SUCCESS", "isDirectory": False},
            ]

        def read_file_by_full_name(self, _full_name: str) -> bytes:
            return json.dumps(
                {
                    "app": "java",
                    "status": "SUCCESS",
                    "record_count": 1,
                    "id_sum": 0,
                }
            ).encode()

    monkeypatch.setattr(e2e_helpers, "OneLakeClient", FakeClient)

    with pytest.raises(RuntimeError, match="Unexpected java result"):
        e2e_helpers.validate_output(
            kind="java",
            stage_info={
                "java_output_relative": "Files/output",
                "java_output_abfss": "abfss://ws@onelake/lh/Files/output",
            },
            workspace_id="ws",
            lakehouse_id="lh",
            attempts=1,
        )
