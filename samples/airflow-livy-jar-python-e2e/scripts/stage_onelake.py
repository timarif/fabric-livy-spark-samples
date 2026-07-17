"""Standalone OneLake staging entry point used by the DAG helper."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from e2e_helpers import stage_for_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--root",
        default=os.environ.get(
            "FABRIC_LIVY_E2E_ROOT",
            str(Path(__file__).resolve().parents[1]),
        ),
    )
    args = parser.parse_args()
    result = stage_for_run(
        run_id=args.run_id,
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment=os.environ.get("FABRIC_ENVIRONMENT", "test"),
        root=args.root,
    )
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
