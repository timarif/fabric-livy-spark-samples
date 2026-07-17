from __future__ import annotations


def test_provider_builds_bearer_authorization_header() -> None:
    from airflow.providers.microsoft.fabric.hooks.connection.rest_connection import (
        MSFabricRestConnection,
    )

    class DummyAuth:
        @staticmethod
        def get_access_token(_scope: str) -> str:
            return "sentinel-token"

    connection = object.__new__(MSFabricRestConnection)
    connection.conn_id = "fabric_livy_e2e_validation"
    connection.auth = DummyAuth()

    headers = connection.get_headers(
        "https://api.fabric.microsoft.com/.default"
    )

    assert headers["Authorization"] == "Bearer sentinel-token"
