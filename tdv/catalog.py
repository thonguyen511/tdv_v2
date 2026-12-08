"""
Encrypted Universe Symbol Catalog (`universe/catalog.parquet.enc`) & Instant `O(1)`
Retrieval Index (`control/symbol_index.csv`).

Enforces:
1. Permanent `(chunk_idx, root_slot, contract_seq)` Immutability Contract:
   - Existing symbols NEVER swap order or move across chunks, even when TradingView's
     `symbol_search/v3` shuffles results weekly or symbols delist/re-list.
   - Brand-new futures contracts on an existing root inherit `(chunk_idx, root_slot)`
     with `contract_seq = max_seq + 1` (staying with their root without pushing neighbors).
   - Brand-new root symbols append strictly to the exchange's tail chunk (`max_chunk_idx`),
     opening `max_chunk_idx + 1` once `tail_root_count >= CHUNK_SIZE`.
2. Deterministic Lifecycle State Machine (`ACTIVE`, `PRE_IPO`, `FROZEN`, `DELISTED`, `RESTRICTED`),
   Day-1 upfront filtering (`EXCLUDED_TEST`, `EXCLUDED_EXPIRED`, `EXCLUDED_DEAD`),
   in-place metadata updates (company name / `description` changes), strict `type == "bond"`
   maturity gating, and `ISIN`/`CUSIP` ticker-rename continuity tracking (`renamed_from`).
"""

from __future__ import annotations

import csv
import io
import re
from datetime import date, datetime, timezone
from typing import Any

import pandas as pd

from tdv.bucket import BucketClient
from tdv.config import (
    BUCKET_CATALOG_PATH,
    BUCKET_SYMBOL_INDEX_PATH,
    CHUNK_SIZE,
    LIFECYCLE_ACTIVE,
    LIFECYCLE_DELISTED,
    LIFECYCLE_FROZEN,
    LIFECYCLE_PRE_IPO,
    LIFECYCLE_RESTRICTED,
    STATUS_ERR_PERMISSION,
    STATUS_ERR_SYMBOL,
    STATUS_OK,
    STATUS_SKIPPED_NO_INTRADAY,
    format_chunk_label,
)
from tdv.crypto import decrypt_dataframe_parquet, encrypt_dataframe_parquet

TEST_SYMBOL_RE = re.compile(r"^(?:.*ZZX|ZVZZ.*|ZBZZ.*|ZXZZ.*|ZTEST.*|TEST\d*)$", re.IGNORECASE)
BOND_MATURITY_RE = re.compile(r"\b(\d{1,2}-[A-Za-z]{3}-\d{4})\b")
FUT_CONTRACT_MY_RE = re.compile(r"([FGHJKMNQUVXZ])(20\d{2})$")
FUT_MONTH_MAP = {
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}

CATALOG_COLUMNS = [
    "full_symbol",
    "exchange",
    "symbol",
    "root_key",
    "chunk_idx",
    "root_slot",
    "contract_seq",
    "asset_type",
    "typespecs",
    "description",
    "isin",
    "cusip",
    "currency_code",
    "ipo_offer_time",
    "lifecycle",
    "known_intraday",   # -1 = unknown, 1 = True, 0 = False
    "last_1d_status",
    "scraped_once",
    "e1_streak",
    "renamed_from",
    "first_seen_run",
    "updated_run",
    "updated_at",
]


def empty_catalog_df() -> pd.DataFrame:
    df = pd.DataFrame(columns=CATALOG_COLUMNS)
    df["chunk_idx"] = df["chunk_idx"].astype("int64")
    df["root_slot"] = df["root_slot"].astype("int64")
    df["contract_seq"] = df["contract_seq"].astype("int64")
    df["known_intraday"] = df["known_intraday"].astype("int64")
    df["scraped_once"] = df["scraped_once"].astype("bool")
    df["e1_streak"] = df["e1_streak"].astype("int64")
    return df


def is_test_placeholder_symbol(symbol: str) -> bool:
    return bool(TEST_SYMBOL_RE.fullmatch(str(symbol or "").strip()))


def is_expired_or_matured_instrument(
    symbol: str,
    asset_type: str,
    description: str,
    typespecs: list[str] | str,
    ref_date: date | None = None,
    grace_days: int = 14,
) -> tuple[bool, str]:
    """
    Determine if a futures contract or bond is > `grace_days` past expiry/maturity.
    NOTE: Bond `description` maturity date parsing (`DD-MMM-YYYY`) is strictly gated on
    `asset_type == "bond"` so stocks or target-date ETFs/funds with dates in their names
    are NEVER misclassified as matured bonds.
    """
    today = ref_date or datetime.now(timezone.utc).date()
    if isinstance(typespecs, str):
        ts_set = {t.strip().lower() for t in typespecs.split(",") if t.strip()}
    else:
        ts_set = {str(t).strip().lower() for t in (typespecs or []) if str(t).strip()}

    if "expired" in ts_set:
        return True, "typespecs_expired"

    atype = str(asset_type or "").strip().lower()
    if atype == "bond" and description:
        m = BOND_MATURITY_RE.search(description)
        if m:
            try:
                mat_dt = datetime.strptime(m.group(1), "%d-%b-%Y").date()
                if (today - mat_dt).days > grace_days:
                    return True, f"bond_matured_{m.group(1)}"
            except ValueError:
                pass

    if atype == "futures":
        fm = FUT_CONTRACT_MY_RE.search(str(symbol or "").strip().upper())
        if fm:
            month = FUT_MONTH_MAP[fm.group(1)]
            year = int(fm.group(2))
            end_day = 28 if month == 2 else 30
            exp_dt = date(year, month, end_day)
            if (today - exp_dt).days > grace_days:
                return True, f"futures_expired_{fm.group(1)}{year}"

    return False, ""


def classify_fresh_candidate(
    rec: dict[str, Any],
    quote_info: dict[str, Any] | None,
    scanner_active: bool,
    ref_date: date | None = None,
    now_ts: float | None = None,
) -> tuple[str, str]:
    """
    Classify a newly discovered candidate from `symbol_search/v3`:
    Returns `(state_or_exclusion, reason)` where `state_or_exclusion` is one of:
      - `EXCLUDED_TEST`: Connectivity test placeholder -> dropped before chunking
      - `EXCLUDED_EXPIRED`: Already-expired futures / matured bond -> dropped before chunking
      - `EXCLUDED_DEAD`: Confirmed `Quote qsd.s == "error"` -> dropped before chunking
      - `RESTRICTED`: Paid-only alternative feed with no price (`E6`)
      - `PRE_IPO`: Unlaunched IPO (`pre-ipo`/`private` or future `ipo_offer_time`) with no price (`P1`)
      - `ACTIVE`: Clean live valid ticket
    """
    sym = str(rec.get("symbol", "")).strip()
    if is_test_placeholder_symbol(sym):
        return "EXCLUDED_TEST", "test_symbol_pattern"

    atype = str(rec.get("asset_type") or rec.get("type") or "").strip().lower()
    desc = str(rec.get("description", "") or "").strip()
    raw_ts = rec.get("typespecs", [])
    if isinstance(raw_ts, str):
        ts_list = [x.strip().lower() for x in raw_ts.split(",") if x.strip()]
    else:
        ts_list = [str(x).strip().lower() for x in (raw_ts or []) if str(x).strip()]

    expired, exp_reason = is_expired_or_matured_instrument(sym, atype, desc, ts_list, ref_date=ref_date)
    if expired:
        return "EXCLUDED_EXPIRED", exp_reason

    q = quote_info or {}
    if q.get("s") == "error" and not scanner_active:
        return "EXCLUDED_DEAD", "quote_nosymbol_error"

    v = q.get("v") or {}
    has_live_price = bool(scanner_active or (v.get("lp") is not None))

    if v.get("alternative") and not has_live_price:
        return LIFECYCLE_RESTRICTED, f"restricted_feed_{v.get('alternative')}"

    cur_epoch = now_ts if now_ts is not None else datetime.now(timezone.utc).timestamp()
    ipo_raw = rec.get("ipo_offer_time")
    future_ipo = False
    if ipo_raw not in (None, "", 0, "0"):
        try:
            future_ipo = float(ipo_raw) > cur_epoch
        except (TypeError, ValueError):
            future_ipo = False

    is_pre_ipo = ("pre-ipo" in ts_list) or ("private" in ts_list) or future_ipo
    if is_pre_ipo and not has_live_price:
        return LIFECYCLE_PRE_IPO, "upcoming_pre_ipo_watch"

    return LIFECYCLE_ACTIVE, "verified_active"


def load_catalog_from_bucket(bucket: BucketClient, fernet_key: bytes) -> pd.DataFrame:
    raw = bucket.download_bytes(BUCKET_CATALOG_PATH, must_exist=False)
    if raw is None:
        return empty_catalog_df()
    df = decrypt_dataframe_parquet(raw, fernet_key)
    for col in CATALOG_COLUMNS:
        if col not in df.columns:
            if col in ("chunk_idx", "root_slot", "contract_seq", "e1_streak"):
                df[col] = 0
            elif col == "known_intraday":
                df[col] = -1
            elif col == "scraped_once":
                df[col] = False
            else:
                df[col] = ""
    return df[CATALOG_COLUMNS].copy()


def build_symbol_index_csv_bytes(catalog_df: pd.DataFrame) -> bytes:
    """
    Build `control/symbol_index.csv` for instant `O(1)` external data retrieval:
    `symbol,exchange,chunk_idx,root_slot,contract_seq,type,lifecycle,isin,description`
    """
    ordered = catalog_df.sort_values(
        by=["exchange", "chunk_idx", "root_slot", "contract_seq"],
        kind="mergesort",
    )
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(
        ["symbol", "exchange", "chunk_idx", "root_slot", "contract_seq", "type", "lifecycle", "isin", "description"]
    )
    for row in ordered.itertuples(index=False):
        writer.writerow(
            [
                row.full_symbol,
                row.exchange,
                int(row.chunk_idx),
                int(row.root_slot),
                int(row.contract_seq),
                row.asset_type,
                row.lifecycle,
                row.isin or "",
                row.description or "",
            ]
        )
    return buf.getvalue().encode("utf-8")


def save_catalog_and_index_to_bucket(
    bucket: BucketClient,
    catalog_df: pd.DataFrame,
    fernet_key: bytes,
) -> None:
    """Atomically persist `universe/catalog.parquet.enc` + `control/symbol_index.csv`."""
    ordered = catalog_df[CATALOG_COLUMNS].sort_values(
        by=["exchange", "chunk_idx", "root_slot", "contract_seq"],
        kind="mergesort",
    ).reset_index(drop=True)
    enc_catalog = encrypt_dataframe_parquet(ordered, fernet_key)
    idx_csv = build_symbol_index_csv_bytes(ordered)
    bucket.upload_files_batch(
        [
            (enc_catalog, BUCKET_CATALOG_PATH),
            (idx_csv, BUCKET_SYMBOL_INDEX_PATH),
        ]
    )


def apply_discovery_harvest_to_catalog(
    existing_df: pd.DataFrame,
    harvest_records: list[dict[str, Any]],
    quotes_map: dict[str, dict[str, Any]],
    scanner_active_set: set[str],
    run_tag: str,
    chunk_size: int = CHUNK_SIZE,
    ref_date: date | None = None,
) -> tuple[pd.DataFrame, list[dict[str, str]]]:
    """
    Reconcile a fresh `symbol_search/v3` harvest against `existing_df`:
      - Day 1 (`existing_df.empty`): Drops test/expired/matured/dead candidates upfront
        before assigning permanent `(chunk_idx, root_slot, contract_seq)`.
      - Weekly Delta (`not existing_df.empty`):
        * NEVER alters `(chunk_idx, root_slot, contract_seq)` of any existing symbol!
        * Updates changed metadata (`description`, `isin`, `cusip`, `currency_code`, `typespecs`) in place.
        * Promotes `PRE_IPO -> ACTIVE`, freezes newly expired/matured `ACTIVE -> FROZEN` (once scraped),
          retires delisted `ACTIVE -> DELISTED`, and links `renamed_from` via `ISIN`/`CUSIP`.
        * Appends new contracts under their root's `(chunk_idx, root_slot)` and new roots at tail chunks.
    Returns `(updated_catalog_df, discovery_audit_events)`.
    """
    now_iso = datetime.now(timezone.utc).isoformat()
    today = ref_date or datetime.now(timezone.utc).date()
    audit_events: list[dict[str, str]] = []

    def _norm_ts(raw_val: Any) -> str:
        if isinstance(raw_val, list):
            return ",".join(str(x).strip() for x in raw_val if str(x).strip())
        return str(raw_val or "").strip()

    # Load existing records into mutable dict keyed by `full_symbol`
    rows_by_sym: dict[str, dict[str, Any]] = {}
    root_placement: dict[tuple[str, str], tuple[int, int]] = {}
    root_max_seq: dict[tuple[str, str], int] = {}
    # exchange -> [tail_chunk_idx, roots_in_tail_chunk, max_root_slot]
    tail_tracker: dict[str, list[int]] = {}
    roots_per_ex_chunk: dict[tuple[str, int], set[str]] = {}

    if not existing_df.empty:
        for rec in existing_df.to_dict("records"):
            fsym = str(rec["full_symbol"])
            ex = str(rec["exchange"])
            rkey = str(rec["root_key"] or fsym)
            c_idx = int(rec["chunk_idx"])
            r_slot = int(rec["root_slot"])
            c_seq = int(rec["contract_seq"])
            rows_by_sym[fsym] = rec

            rk_pair = (ex, rkey)
            if rk_pair not in root_placement:
                root_placement[rk_pair] = (c_idx, r_slot)
            root_max_seq[rk_pair] = max(root_max_seq.get(rk_pair, 0), c_seq)
            roots_per_ex_chunk.setdefault((ex, c_idx), set()).add(rkey)

            cur = tail_tracker.get(ex)
            if cur is None:
                tail_tracker[ex] = [c_idx, 0, r_slot]
            else:
                if c_idx > cur[0]:
                    cur[0] = c_idx
                if r_slot > cur[2]:
                    cur[2] = r_slot

        for ex, cur in tail_tracker.items():
            cur[1] = len(roots_per_ex_chunk.get((ex, cur[0]), set()))

    def _allocate_permanent_slot(ex: str, fsym: str, rkey: str) -> tuple[int, int, int]:
        rk_pair = (ex, rkey)
        if rk_pair in root_placement:
            c_idx, r_slot = root_placement[rk_pair]
            seq = root_max_seq[rk_pair] + 1
            root_max_seq[rk_pair] = seq
            return c_idx, r_slot, seq

        cur = tail_tracker.get(ex)
        if cur is None:
            c_idx, count_in_tail, next_r_slot = 1, 0, 1
        else:
            c_idx, count_in_tail, max_r_slot = cur[0], cur[1], cur[2]
            next_r_slot = max_r_slot + 1
            if count_in_tail >= chunk_size:
                c_idx += 1
                count_in_tail = 0

        root_placement[rk_pair] = (c_idx, next_r_slot)
        root_max_seq[rk_pair] = 1
        tail_tracker[ex] = [c_idx, count_in_tail + 1, next_r_slot]
        return c_idx, next_r_slot, 1

    live_map: dict[str, dict[str, Any]] = {}
    for raw in harvest_records:
        ex = str(raw["exchange"]).strip().upper()
        sym = str(raw["symbol"]).strip()
        if ex and sym:
            live_map[f"{ex}:{sym}"] = raw

    recently_delisted_isin: dict[str, str] = {}
    recently_delisted_cusip: dict[str, str] = {}

    # 1. Reconcile ALL existing catalog symbols in place (NEVER modifying chunk_idx/root_slot/contract_seq!)
    for fsym, row in rows_by_sym.items():
        live_rec = live_map.get(fsym)
        q_info = quotes_map.get(fsym, {})
        is_scan_live = fsym in scanner_active_set
        old_state = str(row["lifecycle"])
        ex = str(row["exchange"])
        c_label = format_chunk_label(ex, int(row["chunk_idx"]))

        # In-place metadata refresh when present in live search
        if live_rec is not None:
            new_desc = str(live_rec.get("description", "") or "").strip()
            new_isin = str(live_rec.get("isin", "") or "").strip()
            new_cusip = str(live_rec.get("cusip", "") or "").strip()
            new_curr = str(live_rec.get("currency_code", "") or "").strip()
            new_ts = _norm_ts(live_rec.get("typespecs"))
            if new_desc and new_desc != str(row.get("description", "")):
                if row.get("description"):
                    audit_events.append(
                        {
                            "run_tag": run_tag,
                            "timestamp_utc": now_iso,
                            "symbol": fsym,
                            "exchange": ex,
                            "chunk": c_label,
                            "event": "METADATA_UPDATED",
                            "old_state": old_state,
                            "new_state": old_state,
                            "reason": f"description_updated:{new_desc[:60]}",
                        }
                    )
                row["description"] = new_desc
            if new_isin:
                row["isin"] = new_isin
            if new_cusip:
                row["cusip"] = new_cusip
            if new_curr:
                row["currency_code"] = new_curr
            if new_ts:
                row["typespecs"] = new_ts

        # State transitions
        if old_state == LIFECYCLE_PRE_IPO:
            v = q_info.get("v") or {}
            if live_rec is not None and (is_scan_live or v.get("lp") is not None):
                row["lifecycle"] = LIFECYCLE_ACTIVE
                row["e1_streak"] = 0
                row["updated_run"] = run_tag
                row["updated_at"] = now_iso
                audit_events.append(
                    {
                        "run_tag": run_tag,
                        "timestamp_utc": now_iso,
                        "symbol": fsym,
                        "exchange": ex,
                        "chunk": c_label,
                        "event": "IPO_PROMOTED",
                        "old_state": old_state,
                        "new_state": LIFECYCLE_ACTIVE,
                        "reason": "live_price_detected",
                    }
                )
            elif live_rec is None and q_info.get("s") == "error":
                row["e1_streak"] = int(row.get("e1_streak", 0)) + 1
                if int(row["e1_streak"]) >= 2:
                    row["lifecycle"] = LIFECYCLE_DELISTED
                    row["updated_run"] = run_tag
                    row["updated_at"] = now_iso
                    audit_events.append(
                        {
                            "run_tag": run_tag,
                            "timestamp_utc": now_iso,
                            "symbol": fsym,
                            "exchange": ex,
                            "chunk": c_label,
                            "event": "PRE_IPO_CANCELED",
                            "old_state": old_state,
                            "new_state": LIFECYCLE_DELISTED,
                            "reason": "removed_from_search_and_quote_error",
                        }
                    )

        elif old_state == LIFECYCLE_ACTIVE:
            expired, exp_reason = is_expired_or_matured_instrument(
                symbol=str(row["symbol"]),
                asset_type=str(row["asset_type"]),
                description=str(row.get("description", "")),
                typespecs=str(row.get("typespecs", "")),
                ref_date=today,
            )
            if bool(row.get("scraped_once")) and expired:
                row["lifecycle"] = LIFECYCLE_FROZEN
                row["updated_run"] = run_tag
                row["updated_at"] = now_iso
                audit_events.append(
                    {
                        "run_tag": run_tag,
                        "timestamp_utc": now_iso,
                        "symbol": fsym,
                        "exchange": ex,
                        "chunk": c_label,
                        "event": "FROZEN",
                        "old_state": old_state,
                        "new_state": LIFECYCLE_FROZEN,
                        "reason": exp_reason,
                    }
                )
                continue

            if live_rec is None and q_info.get("s") == "error":
                row["e1_streak"] = int(row.get("e1_streak", 0)) + 1
                if int(row["e1_streak"]) >= 2 or str(row.get("last_1d_status")) == STATUS_ERR_SYMBOL:
                    row["lifecycle"] = LIFECYCLE_DELISTED
                    row["updated_run"] = run_tag
                    row["updated_at"] = now_iso
                    if row.get("isin"):
                        recently_delisted_isin[str(row["isin"])] = fsym
                    if row.get("cusip"):
                        recently_delisted_cusip[str(row["cusip"])] = fsym
                    audit_events.append(
                        {
                            "run_tag": run_tag,
                            "timestamp_utc": now_iso,
                            "symbol": fsym,
                            "exchange": ex,
                            "chunk": c_label,
                            "event": "DELISTED",
                            "old_state": old_state,
                            "new_state": LIFECYCLE_DELISTED,
                            "reason": "absent_from_search_and_quote_error",
                        }
                    )
            elif live_rec is not None:
                row["e1_streak"] = 0

        elif old_state == LIFECYCLE_DELISTED:
            if row.get("isin"):
                recently_delisted_isin.setdefault(str(row["isin"]), fsym)
            if row.get("cusip"):
                recently_delisted_cusip.setdefault(str(row["cusip"]), fsym)
            if live_rec is not None and q_info.get("s") != "error":
                v = q_info.get("v") or {}
                if is_scan_live or q_info.get("s") == "ok" or v.get("lp") is not None:
                    row["lifecycle"] = LIFECYCLE_ACTIVE
                    row["e1_streak"] = 0
                    row["updated_run"] = run_tag
                    row["updated_at"] = now_iso
                    audit_events.append(
                        {
                            "run_tag": run_tag,
                            "timestamp_utc": now_iso,
                            "symbol": fsym,
                            "exchange": ex,
                            "chunk": c_label,
                            "event": "RELISTED",
                            "old_state": old_state,
                            "new_state": LIFECYCLE_ACTIVE,
                            "reason": "reappeared_in_search_with_valid_quote",
                        }
                    )

    # 2. Deterministically sort ONLY brand-new symbols and assign permanent slots
    new_candidates = [
        rec for fsym, rec in live_map.items()
        if fsym not in rows_by_sym
    ]
    new_candidates.sort(
        key=lambda r: (
            str(r["exchange"]).strip().upper(),
            str(r.get("root_key") or f"{str(r['exchange']).strip().upper()}:{str(r['symbol']).strip()}"),
            int(r.get("contract_order", 0)),
            str(r["symbol"]).strip(),
        )
    )

    is_day1 = len(rows_by_sym) == 0
    for rec in new_candidates:
        ex = str(rec["exchange"]).strip().upper()
        sym = str(rec["symbol"]).strip()
        fsym = f"{ex}:{sym}"
        rkey = str(rec.get("root_key") or fsym).strip()
        state, reason = classify_fresh_candidate(
            rec=rec,
            quote_info=quotes_map.get(fsym),
            scanner_active=(fsym in scanner_active_set),
            ref_date=today,
        )
        if state.startswith("EXCLUDED_"):
            audit_events.append(
                {
                    "run_tag": run_tag,
                    "timestamp_utc": now_iso,
                    "symbol": fsym,
                    "exchange": ex,
                    "chunk": "-",
                    "event": "EXCLUDED_DAY1" if is_day1 else state,
                    "old_state": "-",
                    "new_state": "DROPPED",
                    "reason": reason,
                }
            )
            continue

        c_idx, r_slot, c_seq = _allocate_permanent_slot(ex, fsym, rkey)
        isin_val = str(rec.get("isin", "") or "").strip()
        cusip_val = str(rec.get("cusip", "") or "").strip()
        renamed_from = ""
        if isin_val and isin_val in recently_delisted_isin:
            renamed_from = recently_delisted_isin[isin_val]
        elif cusip_val and cusip_val in recently_delisted_cusip:
            renamed_from = recently_delisted_cusip[cusip_val]

        rows_by_sym[fsym] = {
            "full_symbol": fsym,
            "exchange": ex,
            "symbol": sym,
            "root_key": rkey,
            "chunk_idx": c_idx,
            "root_slot": r_slot,
            "contract_seq": c_seq,
            "asset_type": str(rec.get("asset_type") or rec.get("type") or "stock").strip().lower(),
            "typespecs": _norm_ts(rec.get("typespecs")),
            "description": str(rec.get("description", "") or "").strip(),
            "isin": isin_val,
            "cusip": cusip_val,
            "currency_code": str(rec.get("currency_code", "") or "").strip(),
            "ipo_offer_time": str(rec.get("ipo_offer_time", "") or "").strip(),
            "lifecycle": state,
            "known_intraday": -1,
            "last_1d_status": "",
            "scraped_once": False,
            "e1_streak": 0,
            "renamed_from": renamed_from,
            "first_seen_run": run_tag,
            "updated_run": run_tag,
            "updated_at": now_iso,
        }
        ev_type = "TICKER_RENAMED" if renamed_from else ("INITIAL_ENROLLED" if is_day1 else "NEW_SYMBOL")
        ev_reason = f"{reason};renamed_from={renamed_from}" if renamed_from else reason
        if not is_day1 or state != LIFECYCLE_ACTIVE:
            audit_events.append(
                {
                    "run_tag": run_tag,
                    "timestamp_utc": now_iso,
                    "symbol": fsym,
                    "exchange": ex,
                    "chunk": format_chunk_label(ex, c_idx),
                    "event": ev_type,
                    "old_state": "-",
                    "new_state": state,
                    "reason": ev_reason,
                }
            )

    if not rows_by_sym:
        return empty_catalog_df(), audit_events

    out_df = pd.DataFrame(list(rows_by_sym.values()))[CATALOG_COLUMNS]
    out_df = out_df.sort_values(
        by=["exchange", "chunk_idx", "root_slot", "contract_seq"],
        kind="mergesort",
    ).reset_index(drop=True)
    return out_df, audit_events


def fold_completed_run_statuses_into_catalog(
    catalog_df: pd.DataFrame,
    symbol_tf_statuses: dict[str, dict[str, str]],
    run_tag: str,
) -> pd.DataFrame:
    """
    Fold completed `(symbol -> {timeframe: status})` scrape results back into `catalog_df`:
      - Marks `scraped_once = True` when `1D == "1"`.
      - Updates `last_1d_status`.
      - Updates `known_intraday` (`1` if any intraday TF == `"1"`, `0` ONLY if non-futures
        reported `E3` across intraday TFs — NEVER locking `futures` to `0` on `E2`!).
      - Updates `e1_streak` / `RESTRICTED` (`E6`).
    """
    if catalog_df.empty or not symbol_tf_statuses:
        return catalog_df

    now_iso = datetime.now(timezone.utc).isoformat()
    records = catalog_df.to_dict("records")
    for row in records:
        fsym = str(row["full_symbol"])
        tf_map = symbol_tf_statuses.get(fsym)
        if not tf_map:
            continue

        st_1d = tf_map.get("1D", "")
        if st_1d:
            row["last_1d_status"] = st_1d
            row["updated_run"] = run_tag
            row["updated_at"] = now_iso

        if st_1d == STATUS_OK:
            row["scraped_once"] = True
            row["e1_streak"] = 0
        elif st_1d == STATUS_ERR_PERMISSION:
            row["lifecycle"] = LIFECYCLE_RESTRICTED
        elif st_1d == STATUS_ERR_SYMBOL:
            row["e1_streak"] = int(row.get("e1_streak", 0)) + 1

        intra_vals = [tf_map.get(iv, "") for iv in ("1", "5", "15", "60", "240") if tf_map.get(iv)]
        if any(v == STATUS_OK for v in intra_vals):
            row["known_intraday"] = 1
        elif (
            intra_vals
            and all(v == STATUS_SKIPPED_NO_INTRADAY for v in intra_vals)
            and str(row.get("asset_type", "")).lower() != "futures"
        ):
            row["known_intraday"] = 0

    return pd.DataFrame(records)[CATALOG_COLUMNS]
