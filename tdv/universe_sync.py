"""
Automated Symbol Discovery & Multi-Signal Lifecycle Engine (`tdv/universe_sync.py`).

Replaces `@src_1` completely inside `Phase 0: tdv-discovery`:
1. Syncs `only-exchange.csv` (GitHub repo) <-> `control/only-exchange.csv` (HF Bucket).
2. Harvests live TradingView symbols via `symbol_search/v3` using 1-request
   `symbols_remaining` overflow detection (`Phase 1` exchange -> `Phase 2` 16 asset
   types -> `Phase 3` adaptive prefix BFS, fetching pages concurrently when `< 10,000`).
3. Runs fast bulk `scanner.tradingview.com/global/scan` HTTP checks + 8-socket WS
   `quote_add_symbols` verification on delta/unconfirmed candidates.
4. Updates `universe/catalog.parquet.enc`, `control/symbol_index.csv`,
   `log/discovery_{year}.csv`, all per-exchange `log/{EXCHANGE}_{year}.csv` headers,
   and publishes `control/queue/{run_tag}/manifest.json`.
"""

from __future__ import annotations

import asyncio
import math
import os
import re
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import TCPConnector, ThreadedResolver

from tdv.bucket import BucketClient
from tdv.catalog import (
    apply_discovery_harvest_to_catalog,
    is_expired_or_matured_instrument,
    is_test_placeholder_symbol,
    load_catalog_from_bucket,
    save_catalog_and_index_to_bucket,
)
from tdv.config import (
    BUCKET_EXCHANGES_PATH,
    CHUNK_SIZE,
    DISCOVERY_NOTEBOOK_ID,
    EXIT_AUTH_FAILED,
    EXIT_ERROR,
    EXIT_OK,
    LIFECYCLE_ACTIVE,
    LIFECYCLE_PRE_IPO,
    STATUS_ERR_SYMBOL,
    get_repo_root,
    resolve_year_from_run_tag,
)
from tdv.crypto import derive_key
from tdv.exchange_log import append_discovery_audit_log, initialize_exchange_logs_for_run
from tdv.jwt_manager import JWTManager, TVAuthError
from tdv.protocol import bulk_probe_quotes_ws
from tdv.task_queue import DynamicTaskQueue, build_queue_manifest

HTML_TAG_RE = re.compile(r"<.*?>")

ASSET_TYPES = [
    "bond",
    "commodity",
    "derivative-metrics",
    "dr",
    "economic",
    "forex",
    "fund",
    "fundamental",
    "futures",
    "index",
    "right",
    "spot",
    "stock",
    "structured",
    "swap",
    "warrant",
]
BFS_CHARS = list("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")


def parse_exchanges_csv_text(text: str) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw_line in (text or "").splitlines():
        code = raw_line.strip().upper()
        if not code or code.startswith("#") or code == "EXCHANGE":
            continue
        if code not in seen:
            seen.add(code)
            out.append(code)
    return sorted(out)


def sync_only_exchange_csv(
    bucket: BucketClient,
    repo_root: Path | None = None,
    exchanges_override: list[str] | None = None,
) -> list[str]:
    """
    Dual-sync `only-exchange.csv` between the GitHub repository and
    `control/only-exchange.csv` in the Hugging Face Storage Bucket.
    """
    if exchanges_override:
        return sorted({ex.strip().upper() for ex in exchanges_override if ex and ex.strip()})

    root = repo_root or get_repo_root()
    repo_csv_path = root / "only-exchange.csv"
    repo_text = repo_csv_path.read_text(encoding="utf-8") if repo_csv_path.exists() else ""
    bucket_raw = bucket.download_bytes(BUCKET_EXCHANGES_PATH, must_exist=False)
    bucket_text = bucket_raw.decode("utf-8") if bucket_raw else ""

    merged = sorted(set(parse_exchanges_csv_text(repo_text)) | set(parse_exchanges_csv_text(bucket_text)))
    synced_text = "\n".join(merged) + "\n"
    if synced_text != bucket_text:
        bucket.upload_bytes(BUCKET_EXCHANGES_PATH, synced_text.encode("utf-8"))
    return merged


def normalize_exchange_code(raw_item: dict[str, Any], queried_exchange: str = "") -> str:
    prefix = str(raw_item.get("prefix") or "").strip()
    if prefix and prefix.lower() != "none":
        code = prefix
    else:
        ex = str(raw_item.get("exchange") or "").strip()
        if " " in ex:
            sid = str(raw_item.get("source_id") or "").strip()
            code = sid if (sid and sid.lower() != "none") else (queried_exchange or ex)
        else:
            code = ex or queried_exchange
    return re.sub(r"[^A-Z0-9_]", "", code.upper())


def strip_html(val: Any) -> str:
    if not val:
        return ""
    return HTML_TAG_RE.sub("", str(val)).strip()


async def _fetch_search_page(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    exchange: str,
    search_type: str,
    prefix: str,
    start: int,
) -> tuple[list[dict[str, Any]], int]:
    """Fetch a single 50-item page from `symbol_search/v3`, returning `(symbols, symbols_remaining)`."""
    params = {
        "text": prefix,
        "exchange": exchange,
        "search_type": search_type,
        "hl": "0",
        "lang": "en",
        "domain": "production",
        "start": str(start),
    }
    async with semaphore:
        for attempt in range(6):
            try:
                async with session.get(
                    "https://symbol-search.tradingview.com/symbol_search/v3/",
                    headers={"Origin": "https://www.tradingview.com"},
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=18),
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        syms = data.get("symbols") or []
                        rem = int(data.get("symbols_remaining", 0) or 0)
                        return syms, rem
                    if resp.status == 400:
                        return [], 0
                    await asyncio.sleep(min(20.0, 1.5 * (2**attempt)))
            except Exception:
                await asyncio.sleep(min(20.0, 1.5 * (2**attempt)))
    return [], 0


async def _harvest_query_all_pages(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    exchange: str,
    search_type: str,
    prefix: str,
) -> tuple[list[dict[str, Any]], bool]:
    """
    Probe `start=0` first:
    - If `len(page0) + symbols_remaining >= 10,000`, immediately returns `([], True)` in 1 HTTP call!
    - Otherwise fetches remaining pages `50 .. (total-1)` concurrently via `asyncio.gather`.
    """
    page0, rem0 = await _fetch_search_page(session, semaphore, exchange, search_type, prefix, 0)
    if not page0:
        return [], False

    total = len(page0) + rem0
    if total >= 10000:
        return [], True

    total_pages = math.ceil(total / 50)
    if total_pages <= 1:
        return page0, False

    tasks = [
        _fetch_search_page(session, semaphore, exchange, search_type, prefix, p * 50)
        for p in range(1, total_pages)
    ]
    pages = await asyncio.gather(*tasks)
    combined = list(page0)
    for syms, _ in pages:
        combined.extend(syms)
    return combined, False


async def _harvest_exchange_symbols(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    exchange: str,
    max_bfs_depth: int = 4,
) -> list[dict[str, Any]]:
    """
    Harvest all raw `symbol_search/v3` records for `exchange` using 3-tier adaptive subdivision.
    """
    collected: dict[tuple[str, str], dict[str, Any]] = {}

    def _ingest_items(items: list[dict[str, Any]]) -> None:
        for it in items:
            if not isinstance(it, dict):
                continue
            sym = strip_html(it.get("symbol"))
            if not sym:
                continue
            ex_code = normalize_exchange_code(it, queried_exchange=exchange)
            key = (ex_code, sym)
            existing = collected.get(key)
            if existing is None:
                collected[key] = it
            else:
                # Consolidate futures `contracts` if both present
                old_c = existing.get("contracts")
                new_c = it.get("contracts")
                if isinstance(new_c, list) and new_c:
                    if not isinstance(old_c, list) or len(new_c) > len(old_c):
                        existing["contracts"] = new_c

    # Tier 1: Broad exchange query (`1` probe if >= 10,000!)
    items1, overflow1 = await _harvest_query_all_pages(session, semaphore, exchange, "", "")
    if not overflow1:
        if not items1:
            # Edge fallback: some exchanges return 0 on empty prefix unless text="A" is probed
            test_a, _ = await _fetch_search_page(session, semaphore, exchange, "", "A", 0)
            if not test_a:
                return []
            overflow1 = True
        else:
            _ingest_items(items1)
            return list(collected.values())

    # Tier 2: Subdivide across 16 asset types concurrently
    tier2_results = await asyncio.gather(
        *[_harvest_query_all_pages(session, semaphore, exchange, atype, "") for atype in ASSET_TYPES]
    )
    overflow_assets: list[str] = []
    for atype, (items2, overflow2) in zip(ASSET_TYPES, tier2_results):
        if overflow2:
            overflow_assets.append(atype)
        elif items2:
            _ingest_items(items2)

    # Tier 3: Adaptive prefix BFS only for `(exchange, asset_type)` pairs >= 10,000
    for atype in overflow_assets:
        frontier = list(BFS_CHARS)
        depth = 1
        while frontier and depth <= max_bfs_depth:
            batch_res = await asyncio.gather(
                *[_harvest_query_all_pages(session, semaphore, exchange, atype, pref) for pref in frontier]
            )
            next_frontier: list[str] = []
            for pref, (items3, overflow3) in zip(frontier, batch_res):
                if overflow3 and depth < max_bfs_depth:
                    for ch in BFS_CHARS:
                        next_frontier.append(pref + ch)
                elif overflow3 and depth >= max_bfs_depth:
                    # Fetch capped 10,000 window at max depth
                    page_tasks = [
                        _fetch_search_page(session, semaphore, exchange, atype, pref, s)
                        for s in range(0, 10000, 50)
                    ]
                    deep_pages = await asyncio.gather(*page_tasks)
                    for d_syms, _ in deep_pages:
                        _ingest_items(d_syms)
                elif items3:
                    _ingest_items(items3)
            frontier = next_frontier
            depth += 1

    return list(collected.values())


def expand_raw_items_to_catalog_candidates(
    raw_items: list[dict[str, Any]],
    allowed_exchanges: set[str] | None = None,
) -> list[dict[str, Any]]:
    """
    Expand raw `symbol_search/v3` records (including `contracts[]` on futures roots)
    into flat candidate dicts ready for verification and catalog reconciliation.
    """
    by_full_sym: dict[str, dict[str, Any]] = {}

    for item in raw_items:
        base_sym = strip_html(item.get("symbol"))
        if not base_sym:
            continue
        ex_code = normalize_exchange_code(item)
        if not ex_code:
            continue
        if allowed_exchanges is not None and ex_code not in allowed_exchanges:
            continue

        root_key = f"{ex_code}:{base_sym}"
        atype = str(item.get("type") or "stock").strip().lower()
        base_desc = strip_html(item.get("description"))
        base_ts = [str(t).strip() for t in (item.get("typespecs") or []) if str(t).strip()]
        isin = str(item.get("isin") or "").strip()
        cusip = str(item.get("cusip") or "").strip()
        curr = str(item.get("currency_code") or "").strip()
        ipo_ts = item.get("ipo_offer_time")

        contracts = item.get("contracts")
        if isinstance(contracts, list) and len(contracts) > 0:
            for order_idx, c in enumerate(contracts, start=1):
                if not isinstance(c, dict):
                    continue
                c_sym = strip_html(c.get("symbol"))
                if not c_sym:
                    continue
                c_pref = re.sub(r"[^A-Z0-9_]", "", str(c.get("prefix") or ex_code).strip().upper()) or ex_code
                if allowed_exchanges is not None and c_pref not in allowed_exchanges:
                    continue
                c_ts = [str(t).strip() for t in (c.get("typespecs") or base_ts) if str(t).strip()]
                c_desc = strip_html(c.get("description")) or base_desc
                fsym = f"{c_pref}:{c_sym}"
                by_full_sym.setdefault(
                    fsym,
                    {
                        "exchange": c_pref,
                        "symbol": c_sym,
                        "root_key": f"{c_pref}:{base_sym}",
                        "contract_order": order_idx,
                        "asset_type": "futures" if atype == "futures" else atype,
                        "typespecs": c_ts,
                        "description": c_desc,
                        "isin": isin,
                        "cusip": cusip,
                        "currency_code": curr,
                        "ipo_offer_time": ipo_ts,
                    },
                )
        else:
            fsym = f"{ex_code}:{base_sym}"
            by_full_sym.setdefault(
                fsym,
                {
                    "exchange": ex_code,
                    "symbol": base_sym,
                    "root_key": root_key,
                    "contract_order": 0,
                    "asset_type": atype,
                    "typespecs": base_ts,
                    "description": base_desc,
                    "isin": isin,
                    "cusip": cusip,
                    "currency_code": curr,
                    "ipo_offer_time": ipo_ts,
                },
            )

    return list(by_full_sym.values())


async def _scan_exchanges_fast_confirm(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    exchanges: list[str],
) -> set[str]:
    """
    Fast bulk HTTP check via `https://scanner.tradingview.com/global/scan` per exchange
    to pre-confirm symbols with live `close != null` (`< 45s` across 353 exchanges),
    minimizing the number of candidates that need WebSocket `quote_add_symbols` probing!
    """
    confirmed: set[str] = set()

    async def _probe_one_exchange(ex: str) -> None:
        payload = {
            "filter": [{"left": "exchange", "operation": "equal", "right": ex}],
            "columns": ["name", "close"],
            "range": [0, 25000],
        }
        async with semaphore:
            try:
                async with session.post(
                    "https://scanner.tradingview.com/global/scan",
                    headers={"Origin": "https://www.tradingview.com"},
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as resp:
                    if resp.status == 200:
                        obj = await resp.json()
                        for row in obj.get("data") or []:
                            sym_id = str(row.get("s") or "").strip()
                            d = row.get("d") or []
                            if sym_id and len(d) >= 2 and d[1] is not None:
                                confirmed.add(sym_id)
            except Exception:
                pass

    await asyncio.gather(*[_probe_one_exchange(ex) for ex in exchanges])
    return confirmed


async def harvest_all_exchanges_async(
    exchanges: list[str],
    http_concurrency: int = 64,
) -> tuple[list[dict[str, Any]], set[str]]:
    """Run async `symbol_search/v3` harvest + bulk `scanner/global/scan` confirmation."""
    connector = TCPConnector(limit=http_concurrency, resolver=ThreadedResolver())
    sem = asyncio.Semaphore(http_concurrency)
    raw_all: list[dict[str, Any]] = []

    async with aiohttp.ClientSession(connector=connector) as session:
        ex_tasks = [_harvest_exchange_symbols(session, sem, ex) for ex in exchanges]
        ex_lists = await asyncio.gather(*ex_tasks)
        for idx, items in enumerate(ex_lists):
            raw_all.extend(items)
            if (idx + 1) % 50 == 0 or (idx + 1) == len(exchanges):
                print(
                    f"[Discovery] symbol_search/v3 progress: {idx + 1}/{len(exchanges)} exchanges "
                    f"({len(raw_all):,} raw records)...",
                    flush=True,
                )

        scanner_confirmed = await _scan_exchanges_fast_confirm(session, asyncio.Semaphore(24), exchanges)

    allowed = set(exchanges)
    candidates = expand_raw_items_to_catalog_candidates(raw_all, allowed_exchanges=allowed)
    return candidates, scanner_confirmed


def run_phase0_discovery(
    run_tag: str,
    exchanges_override: list[str] | None = None,
    max_symbols_per_exchange: int | None = None,
) -> int:
    """
    Full `Phase 0: tdv-discovery` pipeline executed before `INITIAL` and every `WEEK_<WWYY>`.
    """
    data_password = os.environ.get("DATA_PASSWORD", "").strip()
    if not data_password:
        print("[Discovery] CRITICAL: DATA_PASSWORD environment variable is not set.", flush=True)
        return EXIT_ERROR

    fernet_key = derive_key(data_password)
    bucket = BucketClient()
    year = resolve_year_from_run_tag(run_tag)

    # 1. Authenticate dedicated Discovery slot (`node_20`, falling back across `0..19`)
    try:
        jwt_mgr = JWTManager(
            notebook_id=DISCOVERY_NOTEBOOK_ID,
            bucket=bucket,
            data_password=data_password,
        )
        disc_jwt = jwt_mgr.get_jwt(force_refresh=False)
    except TVAuthError as auth_exc:
        print(f"[Discovery] {auth_exc}", flush=True)
        return EXIT_AUTH_FAILED

    # 2. Dual-sync `only-exchange.csv`
    exchanges = sync_only_exchange_csv(bucket=bucket, exchanges_override=exchanges_override)
    print(
        f"=================================================================\n"
        f" [TDV v2 PHASE 0 DISCOVERY] Run: {run_tag} | Year: {year}\n"
        f" Bucket: {bucket.bucket_id} | Exchanges: {len(exchanges)}\n"
        f"=================================================================",
        flush=True,
    )

    # 3. Load existing encrypted catalog (`empty` on fresh Day-1 `INITIAL`)
    existing_catalog = load_catalog_from_bucket(bucket, fernet_key)
    is_day1 = existing_catalog.empty

    # 4. Async harvest from `symbol_search/v3` + fast Scanner confirmation
    candidates, scanner_active = asyncio.run(harvest_all_exchanges_async(exchanges))
    if max_symbols_per_exchange is not None and max_symbols_per_exchange > 0:
        capped: list[dict[str, Any]] = []
        per_ex_cnt: dict[str, int] = {}
        for c in candidates:
            ex = c["exchange"]
            if per_ex_cnt.get(ex, 0) < max_symbols_per_exchange:
                capped.append(c)
                per_ex_cnt[ex] = per_ex_cnt.get(ex, 0) + 1
        candidates = capped

    print(
        f"[Discovery] Harvested {len(candidates):,} expanded symbol/contract candidates "
        f"({len(scanner_active):,} pre-confirmed active by Scanner API).",
        flush=True,
    )

    # 5. Select delta/unconfirmed symbols requiring WebSocket `quote_add_symbols` probing
    existing_set = set(existing_catalog["full_symbol"].tolist()) if not is_day1 else set()
    live_set = {f"{c['exchange']}:{c['symbol']}" for c in candidates}

    ws_probe_targets: list[str] = []
    for c in candidates:
        fsym = f"{c['exchange']}:{c['symbol']}"
        if fsym in existing_set:
            continue
        if is_test_placeholder_symbol(c["symbol"]):
            continue
        expired, _ = is_expired_or_matured_instrument(
            c["symbol"], c["asset_type"], c.get("description", ""), c.get("typespecs", [])
        )
        if expired:
            continue
        # Only need WS quote probe if Scanner did not already confirm a live price!
        if fsym not in scanner_active:
            ws_probe_targets.append(fsym)

    if not is_day1:
        for row in existing_catalog.itertuples(index=False):
            fsym = str(row.full_symbol)
            st = str(row.lifecycle)
            if st == LIFECYCLE_PRE_IPO and fsym not in scanner_active:
                ws_probe_targets.append(fsym)
            elif st == LIFECYCLE_ACTIVE and fsym not in live_set:
                ws_probe_targets.append(fsym)
            elif str(row.last_1d_status) == STATUS_ERR_SYMBOL and fsym not in scanner_active:
                ws_probe_targets.append(fsym)

    ws_probe_targets = list(dict.fromkeys(ws_probe_targets))
    print(f"[Discovery] Probing {len(ws_probe_targets):,} delta/unconfirmed tickers over 8 Quote WebSockets...", flush=True)
    quotes_map = bulk_probe_quotes_ws(ws_probe_targets, jwt_token=disc_jwt, num_sockets=8, batch_size=300)

    # 6. Apply Lifecycle State Machine & Permanent `(chunk_idx, root_slot, contract_seq)` Placement
    updated_catalog, audit_events = apply_discovery_harvest_to_catalog(
        existing_df=existing_catalog,
        harvest_records=candidates,
        quotes_map=quotes_map,
        scanner_active_set=scanner_active,
        run_tag=run_tag,
        chunk_size=CHUNK_SIZE,
    )

    active_cnt = int((updated_catalog["lifecycle"] == LIFECYCLE_ACTIVE).sum()) if not updated_catalog.empty else 0
    print(
        f"[Discovery] Catalog updated: {len(updated_catalog):,} total cataloged symbols "
        f"({active_cnt:,} ACTIVE, {len(audit_events):,} audit event(s)).",
        flush=True,
    )

    # 7. Persist `universe/catalog.parquet.enc` + `control/symbol_index.csv` + `log/discovery_{year}.csv`
    save_catalog_and_index_to_bucket(bucket, updated_catalog, fernet_key)
    append_discovery_audit_log(bucket, audit_events, year=year)

    # 8. Pre-initialize all per-exchange `log/{EXCHANGE}_{year}.csv` files & publish dynamic queue manifest
    updated_logs_cnt = initialize_exchange_logs_for_run(
        bucket=bucket,
        catalog_df=updated_catalog,
        run_tag=run_tag,
        year=year,
    )
    manifest = build_queue_manifest(updated_catalog, run_tag=run_tag, year=year)
    queue_coord = DynamicTaskQueue(bucket=bucket, run_tag=run_tag)
    queue_coord.save_manifest(manifest)

    print(
        f"[Discovery] Phase 0 COMPLETE for {run_tag}: initialized {updated_logs_cnt} exchange CSV log(s) "
        f"and published {manifest['total_tasks']} dynamic chunk task(s) to queue!",
        flush=True,
    )
    return EXIT_OK
