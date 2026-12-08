"""
Phase 1 Entrypoint (`tdv.phase1_initial`): Dynamic Initial Full Historical Scan (`(8, flex)`).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tdv.config import COOKIE_MODE_FLEX
from tdv.pipeline import run_node_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 Phase 1: Initial Dynamic Full Historical Scan")
    parser.add_argument(
        "--notebook-id",
        type=int,
        default=int(os.environ.get("NOTEBOOK_ID", "0")),
        help="Worker node index (0..19)",
    )
    parser.add_argument(
        "--max-chunks",
        type=int,
        default=None,
        help="Optional cap on chunks to claim (for testing)",
    )
    args = parser.parse_args()

    return run_node_pipeline(
        notebook_id=args.notebook_id,
        fetch_full_history=True,
        run_tag="INITIAL",
        max_chunks=args.max_chunks,
        cookie_mode=COOKIE_MODE_FLEX,
    )


if __name__ == "__main__":
    raise SystemExit(main())
