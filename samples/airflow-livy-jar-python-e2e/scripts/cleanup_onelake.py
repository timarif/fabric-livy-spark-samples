"""Idempotently delete one staged E2E run tree from OneLake."""

from __future__ import annotations

import argparse
import os

from e2e_helpers import OneLakeClient


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-key", required=True)
    parser.add_argument(
        "--environment",
        default=os.environ.get("FABRIC_ENVIRONMENT", "test"),
    )
    args = parser.parse_args()

    workspace_id = os.environ["FABRIC_WORKSPACE_ID"]
    lakehouse_id = os.environ["FABRIC_LAKEHOUSE_ID"]
    relative = f"Files/livy-e2e/{args.environment}/{args.run_key}"
    deleted = OneLakeClient(workspace_id, lakehouse_id).delete_tree(relative)
    print(f"CLEANUP_OK: {relative} deleted={deleted}")


if __name__ == "__main__":
    main()
