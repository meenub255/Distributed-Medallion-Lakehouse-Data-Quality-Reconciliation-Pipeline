"""One-command entrypoint to run the full Medallion Lakehouse & DQ Reconciliation pipeline locally."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from local_runner.pipeline import run_local_pipeline


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Medallion Lakehouse (Bronze-Silver-Gold) & DQ Reconciliation Pipeline locally."
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip live FX REST API call and use fallback FX snapshot.",
    )
    parser.add_argument(
        "--reuse-raw",
        action="store_true",
        help="Reuse existing raw files in data/raw instead of regenerating.",
    )
    args = parser.parse_args()

    result = run_local_pipeline(
        regenerate_data=not args.reuse_raw,
        allow_network=not args.offline,
    )
    print(json.dumps(result, indent=2, default=str))

    if not result["reconciliation_passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

