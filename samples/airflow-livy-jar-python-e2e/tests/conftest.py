from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"

if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
os.environ.setdefault("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite://")
os.environ.setdefault("FABRIC_ENVIRONMENT", "test")
os.environ.setdefault(
    "FABRIC_WORKSPACE_ID",
    "00000000-0000-0000-0000-000000000001",
)
os.environ.setdefault(
    "FABRIC_LAKEHOUSE_ID",
    "00000000-0000-0000-0000-000000000002",
)
os.environ.setdefault("FABRIC_CONN_ID", "fabric_livy_e2e")
os.environ.setdefault("FABRIC_LIVY_E2E_ROOT", str(ROOT))
os.environ.setdefault("FABRIC_LIVY_E2E_CONN_TYPE_WORKAROUND", "1")


@pytest.fixture
def sample_root() -> Path:
    return ROOT
