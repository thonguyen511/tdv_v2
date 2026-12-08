"""
Phase 2 Entrypoint (`tdv.phase2_weekly`): Dynamic Weekly Full-Depth Scan (`(8, free)`).
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tdv.config import COOKIE_MODE_FREE, compute_weekly_run_tag
from tdv.pipeline import run_node_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 Phase 2: Weekly Dynamic Scan")
    parser.add_argument(
        "--notebook-id",
        type=int,
        default=int(os.environ.get("NOTEBOOK_ID", "0")),
        help="Worker node index (0..19)",
    )
    parser.add_argument(
        "--run-tag",
        type=str,
        default=os.environ.get("WEEK_TAG", "").strip() or None,
        help="Optional explicit weekly tag (e.g. WEEK_4926)",
    )
    parser.add_argument(
        "--max-chunks",
        type=int,
        default=None,
        help="Optional cap on chunks to claim (for testing)",
    )
    args = parser.parse_args()

    run_tag = args.run_tag or compute_weekly_run_tag()
    return run_node_pipeline(
        notebook_id=args.notebook_id,
        fetch_full_history=True,
        run_tag=run_tag,
        max_chunks=args.max_chunks,
        cookie_mode=COOKIE_MODE_FREE,
    )


if __name__ == "__main__":
    raise SystemExit(main())
