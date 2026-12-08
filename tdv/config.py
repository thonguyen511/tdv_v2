"""
Central configuration, status codes, timing budgets, and Hugging Face Bucket paths
for `tdv v2` (`github/tdv_v2`).
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Repository & Storage Identifiers
# ---------------------------------------------------------------------------
DEFAULT_HF_BUCKET_ID = "thonguyen511/tdv_v2"
DEFAULT_GITHUB_REPO = "thonguyen511/tdv_v2"
DEFAULT_FREE_WS_URL = "wss://data.tradingview.com/socket.io/websocket?from=chart%2F&type=chart"
DEFAULT_PREMIUM_WS_URL = "wss://prodata.tradingview.com/socket.io/websocket?from=chart%2F&type=chart"


def get_ws_url(is_premium: bool = False) -> str:
    """Return the TradingView WebSocket URL for Free or Premium/Ultimate workers."""
    if is_premium:
        override = (
            os.environ.get("TV_PREMIUM_WS_URL", "").strip()
            or os.environ.get("TV_ULTIMATE_WS_URL", "").strip()
        )
        if override:
            return override
        return DEFAULT_PREMIUM_WS_URL
    return os.environ.get("TV_FREE_WS_URL", "").strip() or DEFAULT_FREE_WS_URL


# ---------------------------------------------------------------------------
# Fleet, JWT Pool & Chunking Parameters
# ---------------------------------------------------------------------------
TOTAL_NOTEBOOKS = 20
DISCOVERY_NOTEBOOK_ID = 20
STANDBY_CALLBACK_NODE_ID = 99
TOTAL_JWT_SLOTS = 21  # node_0..node_19 for workers + node_20 dedicated for Phase 0 discovery / spare
NODES_PER_KAGGLE_ACCOUNT = 5
TOTAL_KAGGLE_ACCOUNTS = 4
CHUNK_SIZE = 2000

# Canonical Kaggle Kernel Slugs & Titles (title MUST slugify 1:1 to slug!)
DISCOVERY_KERNEL_SLUG = "tdv-v2-discovery"
DISCOVERY_KERNEL_TITLE = "TDV v2 Discovery"
STANDBY_KERNEL_SLUG = "tdv-v2-standby"
STANDBY_KERNEL_TITLE = "TDV v2 Standby"


def get_worker_kernel_slug(node_id: int) -> str:
    return f"tdv-v2-node-{int(node_id)}"


def get_worker_kernel_title(node_id: int) -> str:
    return f"TDV v2 Node {int(node_id)}"

DEFAULT_ACCOUNT_USERNAMES: dict[int, str] = {
    0: "thonguyen511",
    1: "hero0511acc",
    2: "tqunacc",
    3: "acc3conheo",
}

TOTAL_WORKERS = 8
FREE_POOL_WORKERS = 8
ULTIMATE_POOL_WORKERS = 5
FREE_DUAL_WORKERS = 3

COOKIE_MODE_FLEX = "flex"
COOKIE_MODE_FREE = "free"

# ---------------------------------------------------------------------------
# Timeframe Definitions (8 timeframes per symbol)
# ---------------------------------------------------------------------------
STAGE1_INTERVAL = "1D"
STAGE2_MACRO_INTERVALS = ["1W", "1M"]
INTRADAY_INTERVALS = ["1", "5", "15", "60", "240"]
DAILY_INTERVALS = ["1D", "1W", "1M"]
ALL_INTERVALS = DAILY_INTERVALS + INTRADAY_INTERVALS

# ---------------------------------------------------------------------------
# Scraping & Retry Parameters (Full Historical Depth + Universal Studies)
# ---------------------------------------------------------------------------
BARS_INITIAL_LOAD = 1_000_000
BARS_MORE_LOAD = 1_000_000
MAX_HISTORY_BATCHES = 1000
MAX_REPLAY_BATCHES = 200
MAX_TASK_RETRIES = 6
MAX_CHUNK_ATTEMPTS = 3

# ---------------------------------------------------------------------------
# Per-Exchange Yearly CSV Log Status Codes (`log/{EXCHANGE}_{yyyy}.csv`)
# ---------------------------------------------------------------------------
STATUS_OK = "1"                    # Scanned & saved (>0 bars)
STATUS_NULL = ""                   # Not scanned yet (or symbol did not exist in prior run)
STATUS_ERR_SYMBOL = "E1"           # Definitive symbol_error ("invalid symbol") or Fake-Spread Fallback
STATUS_ERR_EMPTY = "E2"            # Definitive series_completed with 0 bars returned
STATUS_SKIPPED_NO_INTRADAY = "E3"  # Intraday skipped (has_intraday=False or unsupported resolution)
STATUS_ERR_TRANSIENT = "E4"        # Transient socket/network/timeout error (retried)
STATUS_ERR_STUDY = "E5"            # Study error
STATUS_ERR_PERMISSION = "E6"       # Restricted exchange feed ("permission denied" / RESTRICTED)
STATUS_ERR_SERIES = "E7"           # Persistent 1D series_error after symbol_resolved & retries (retried)
STATUS_PRE_IPO = "P1"              # Pre-IPO watch symbol (not yet trading; checked weekly in Phase 0)
STATUS_FROZEN = "F1"               # Matured bond / expired futures contract frozen after historical capture
STATUS_DELISTED = "D1"             # Confirmed retired/delisted symbol (slot & historical Parquet preserved)

# Symbol Lifecycle States in `universe/catalog.parquet.enc`
LIFECYCLE_ACTIVE = "ACTIVE"
LIFECYCLE_PRE_IPO = "PRE_IPO"
LIFECYCLE_FROZEN = "FROZEN"
LIFECYCLE_DELISTED = "DELISTED"
LIFECYCLE_RESTRICTED = "RESTRICTED"

LIFECYCLE_TO_LOG_STATUS: dict[str, str] = {
    LIFECYCLE_PRE_IPO: STATUS_PRE_IPO,
    LIFECYCLE_FROZEN: STATUS_FROZEN,
    LIFECYCLE_DELISTED: STATUS_DELISTED,
    LIFECYCLE_RESTRICTED: STATUS_ERR_PERMISSION,
}

DEFINITIVE_DONE_STATUSES = frozenset({
    STATUS_OK,
    STATUS_ERR_SYMBOL,
    STATUS_ERR_EMPTY,
    STATUS_SKIPPED_NO_INTRADAY,
    STATUS_ERR_PERMISSION,
    STATUS_PRE_IPO,
    STATUS_FROZEN,
    STATUS_DELISTED,
})

RETRYABLE_ERROR_STATUSES = frozenset({
    STATUS_NULL,
    STATUS_ERR_TRANSIENT,
    STATUS_ERR_SERIES,
})

# ---------------------------------------------------------------------------
# Dynamic Queue Lease, Supervisor & Peer-to-Peer Standby Relay Timing
# ---------------------------------------------------------------------------
# HF Hub `uploaded_at` has millisecond resolution; 2.0s barrier guarantees strict total order
QUEUE_ACQUIRE_BARRIER_SECONDS = 2.0
QUEUE_LEASE_TTL_SECONDS = 2700      # 45 minutes lease expiry for hard-crashed VMs
QUEUE_HEARTBEAT_SECONDS = 600       # 10 minutes background lease refresh

# Kaggle hard cap is 12h (43,200s); 11h 45m (42,300s) leaves 15m for clean flush & receipt upload
DEFAULT_TIMEOUT_SECONDS = 42300

# Standby sleeps at most 11h 00m (39,600s), leaving a full 60-minute in-container margin
# to push and verify the next Kaggle standby peer-to-peer without touching GitHub Actions.
STANDBY_SLEEP_BUDGET_SECONDS = 39600
STANDBY_MAX_SESSION_SECONDS = STANDBY_SLEEP_BUDGET_SECONDS

# Boot verification parameters ('queued' is accepted as healthy after timeout_seconds!)
BOOT_VERIFY_TIMEOUT_SECONDS = 90
BOOT_VERIFY_STABLE_SECONDS = 20
BOOT_VERIFY_POLL_INTERVAL_SECONDS = 10

RATE_LIMIT_COOLDOWN_SECONDS = 900   # 15 minutes
ERROR_COOLDOWN_SECONDS = 300        # 5 minutes
MAX_CONSECUTIVE_NODE_FAILURES = 6
MAX_ALLOWED_MISSING_RATE_PCT = 2.0

# ---------------------------------------------------------------------------
# Process Exit Codes
# ---------------------------------------------------------------------------
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_RATE_LIMITED = 2
EXIT_AUTH_FAILED = 3

# ---------------------------------------------------------------------------
# Unified Hugging Face Bucket Paths
# ---------------------------------------------------------------------------
BUCKET_STATE_PATH = "control/state.json"
BUCKET_EXCHANGES_PATH = "control/only-exchange.csv"
BUCKET_SYMBOL_INDEX_PATH = "control/symbol_index.csv"
BUCKET_JWT_DIR = "control/jwt"
BUCKET_NODES_RECEIPT_DIR = "control/nodes"
BUCKET_CATALOG_PATH = "universe/catalog.parquet.enc"

_CHUNK_LABEL_RE = re.compile(r"^\s*([^\[\]]+?)\s*\[\s*(\d+)\s*\]\s*$")


def sanitize_exchange_filename(exchange: str) -> str:
    """Return a filesystem/bucket-safe uppercase exchange token."""
    return re.sub(r"[^A-Z0-9_]", "_", str(exchange).strip().upper())


def format_chunk_label(exchange: str, chunk_idx: int) -> str:
    """Format a chunk column value as `EXCHANGE [N]` (e.g. `NASDAQ [1]`)."""
    return f"{exchange.strip()} [{int(chunk_idx)}]"


def parse_chunk_label(label: str, fallback_exchange: str = "") -> tuple[str, int]:
    """Parse `EXCHANGE [N]` (or legacy integer `N`) into `(exchange, chunk_idx)`."""
    raw = str(label or "").strip()
    m = _CHUNK_LABEL_RE.match(raw)
    if m:
        return m.group(1).strip(), int(m.group(2))
    try:
        return fallback_exchange.strip(), int(raw)
    except ValueError:
        return fallback_exchange.strip(), 1


def get_jwt_bucket_path(slot_id: int) -> str:
    return f"{BUCKET_JWT_DIR}/node_{int(slot_id)}.json.enc"


def get_node_receipt_bucket_path(node_id: int | str) -> str:
    if str(node_id) == "discovery" or int(node_id) == DISCOVERY_NOTEBOOK_ID:
        return f"{BUCKET_NODES_RECEIPT_DIR}/discovery.json"
    return f"{BUCKET_NODES_RECEIPT_DIR}/node_{int(node_id)}.json"


def get_queue_prefix(run_tag: str) -> str:
    return f"control/queue/{run_tag.strip()}"


def get_queue_manifest_bucket_path(run_tag: str) -> str:
    return f"{get_queue_prefix(run_tag)}/manifest.json"


def get_log_delta_bucket_path(run_tag: str, exchange: str, chunk_idx: int) -> str:
    ex = sanitize_exchange_filename(exchange)
    return f"control/log_deltas/{run_tag.strip()}/{ex}/chunk_{int(chunk_idx):04d}.json"


def get_log_delta_exchange_prefix(run_tag: str, exchange: str) -> str:
    ex = sanitize_exchange_filename(exchange)
    return f"control/log_deltas/{run_tag.strip()}/{ex}"


def get_log_lock_prefix(run_tag: str, exchange: str) -> str:
    ex = sanitize_exchange_filename(exchange)
    return f"control/log_locks/{run_tag.strip()}/{ex}"


def get_exchange_yearly_log_bucket_path(exchange: str, year: int) -> str:
    ex = sanitize_exchange_filename(exchange)
    return f"log/{ex}_{int(year)}.csv"


def get_discovery_yearly_log_bucket_path(year: int) -> str:
    return f"log/discovery_{int(year)}.csv"


def get_chunk_bucket_path(exchange: str, interval: str, chunk_idx: int) -> str:
    ex = sanitize_exchange_filename(exchange)
    return f"data/{ex}/{interval}/{ex}_{interval}_chunk_{int(chunk_idx)}.parquet.enc"


def resolve_year_from_run_tag(run_tag: str, now: datetime | None = None) -> int:
    """Resolve 4-digit calendar year from `WEEK_<WWYY>` or current UTC year for `INITIAL`."""
    current = now or datetime.now(timezone.utc)
    tag = (run_tag or "").strip().upper()
    if tag.startswith("WEEK_") and len(tag) == 9 and tag[5:].isdigit():
        yy = int(tag[7:9])
        return 2000 + yy
    return current.year


def compute_weekly_run_tag(dt: datetime | None = None) -> str:
    """Return `WEEK_<WWYY>` in UTC (e.g. `WEEK_4926`)."""
    now = dt or datetime.now(timezone.utc)
    return f"WEEK_{now.strftime('%W%y')}"


def compute_next_monday_utc(now: datetime | None = None) -> datetime:
    """Compute the next Monday `00:00:00 UTC` strictly in the future."""
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    else:
        current = current.astimezone(timezone.utc)
    days_ahead = (7 - current.weekday()) % 7
    next_mon = (current + timedelta(days=days_ahead)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    if next_mon <= current:
        next_mon += timedelta(days=7)
    return next_mon


def get_repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def get_staging_root() -> Path:
    custom = os.environ.get("TDV_STAGING_DIR", "").strip()
    if custom:
        return Path(custom)
    return Path("/tmp/tdv_v2_staging") if os.name != "nt" else (get_repo_root() / "staging")

