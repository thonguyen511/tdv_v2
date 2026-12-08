"""
Phase 0 Entrypoint (`tdv.phase0_discovery`): Automated Universe Discovery & Queue Publisher.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tdv.config import compute_weekly_run_tag
from tdv.universe_sync import run_phase0_discovery


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 Phase 0: Automated Universe Discovery")
    parser.add_argument(
        "--run-tag",
        type=str,
        default=os.environ.get("WEEK_TAG", "").strip() or "INITIAL",
        help="Target run tag ('INITIAL' or 'WEEK_<WWYY>')",
    )
    parser.add_argument(
        "--exchanges",
        type=str,
        default=os.environ.get("TDV_EXCHANGES_FILTER", "").strip(),
        help="Optional comma-separated exchange subset (for smoke testing)",
    )
    parser.add_argument(
        "--max-symbols-per-exchange",
        type=int,
        default=int(os.environ["TDV_MAX_SYMBOLS_PER_EXCHANGE"]) if os.environ.get("TDV_MAX_SYMBOLS_PER_EXCHANGE", "").strip().isdigit() else None,
        help="Optional cap on symbols per exchange (for smoke testing)",
    )
    args = parser.parse_args()

    run_tag = args.run_tag.strip() or compute_weekly_run_tag()
    ex_override = [x.strip().upper() for x in args.exchanges.split(",") if x.strip()] if args.exchanges else None
    return run_phase0_discovery(
        run_tag=run_tag,
        exchanges_override=ex_override,
        max_symbols_per_exchange=args.max_symbols_per_exchange,
    )


if __name__ == "__main__":
    raise SystemExit(main())
