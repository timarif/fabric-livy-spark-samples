"""Run the isolated Livy E2E pytest suite."""

from __future__ import annotations

from pathlib import Path

import pytest


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    exit_code = pytest.main([str(root / "tests"), "-q"])
    if exit_code == pytest.ExitCode.OK:
        print("LOCAL_VALIDATION_OK: Livy E2E pytest suite passed.")
    return int(exit_code)


if __name__ == "__main__":
    raise SystemExit(main())
