"""
Dynamic Work-Stealing Two-Stage Execution Pipeline (`tdv/pipeline.py`).

Replaces static `map.json` assignment with `DynamicTaskQueue`:
- Node `i` claims `task_{i:04d}` at startup (`0` contention), then continuously
  claims the next highest-priority unclaimed `(exchange, chunk_idx)` task until
  the global queue is 100% completed (or `--max-chunks` is reached).
- Maintains a `LeaseHeartbeat` background daemon while scraping each chunk,
  releases the lease immediately on `SIGTERM` / `RATE_LIMITED` / high transient error
  (so another healthy node on a different IP/account can heal it immediately),
  verifies pre-commit lease fencing, commits `.parquet.enc` + per-chunk `log_deltas`
  shard + `done/{task_id}.json` + claim deletion in ONE atomic `batch_bucket_files`
  transaction, and compacts `log/{EXCHANGE}_{yyyy}.csv` via mutex-guarded single writer.
"""

from __future__ import annotations

import gc
import json
import os
import shutil
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from tdv.bucket import BucketClient
from tdv.config import (
    ALL_INTERVALS,
    COOKIE_MODE_FLEX,
    COOKIE_MODE_FREE,
    DEFINITIVE_DONE_STATUSES,
    EXIT_AUTH_FAILED,
    EXIT_ERROR,
    EXIT_OK,
    EXIT_RATE_LIMITED,
    INTRADAY_INTERVALS,
    MAX_ALLOWED_MISSING_RATE_PCT,
    MAX_CHUNK_ATTEMPTS,
    STAGE1_INTERVAL,
    STAGE2_MACRO_INTERVALS,
    STATUS_ERR_EMPTY,
    STATUS_ERR_PERMISSION,
    STATUS_ERR_SERIES,
    STATUS_ERR_SYMBOL,
    STATUS_ERR_TRANSIENT,
    STATUS_OK,
    STATUS_SKIPPED_NO_INTRADAY,
    TOTAL_NOTEBOOKS,
    TOTAL_WORKERS,
    ULTIMATE_POOL_WORKERS,
    compute_weekly_run_tag,
    get_chunk_bucket_path,
    get_log_delta_bucket_path,
    get_log_delta_exchange_prefix,
    get_queue_prefix,
    get_staging_root,
    resolve_year_from_run_tag,
)
from tdv.crypto import derive_key, encrypt_dataframe_parquet
from tdv.exchange_log import (
    compact_exchange_log,
    flush_all_pending_log_deltas,
    load_chunk_delta_shard,
    serialize_chunk_delta_shard,
)
from tdv.jwt_manager import JWTManager, TokenCoordinator, TVAuthError
from tdv.protocol import _sanitize_event_tuple, resolve_live_study_descriptors, verify_cookie_tier
from tdv.task_queue import DynamicTaskQueue, LeaseHeartbeat
from tdv.worker import ChunkExecutionContext, TaskItem, run_task_batch_with_retries

COLUMNS_EVENT = [
    "symbol",
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "raw_split",
    "raw_dividend",
    "raw_earnings",
    "raw_roll",
]
COLUMNS_LEGACY_12 = COLUMNS_EVENT + ["last_splits"]
COLUMNS_STANDARD = ["symbol", "time", "open", "high", "low", "close", "volume"]
EVENT_COLUMNS = ("raw_split", "raw_dividend", "raw_earnings", "raw_roll")


def _merge_and_encrypt_interval_chunk(
    bucket: BucketClient,
    exchange: str,
    interval: str,
    chunk_idx: int,
    new_rows: list[Any],
    fernet_key: bytes,
) -> tuple[bytes, dict[str, int]]:
    """
    Download existing `.parquet.enc` chunk (if present), merge `new_rows` deduplicated
    by `["symbol", "time"]` (`keep="last"`), preserve non-null corporate events on
    overlapping bars, sort by `["symbol", "time"]`, and encrypt with Fernet.
    """
    if new_rows and isinstance(new_rows[0], pd.DataFrame):
        new_df = pd.concat(new_rows, ignore_index=True)
    else:
        row_len = len(new_rows[0]) if new_rows else 7
        cols = COLUMNS_LEGACY_12 if row_len == 12 else (COLUMNS_EVENT if row_len == 11 else COLUMNS_STANDARD)
        new_df = pd.DataFrame(new_rows, columns=cols)

    new_symbol_counts = {str(k): int(v) for k, v in new_df["symbol"].value_counts().to_dict().items()}

    existing_df, exists_on_bucket = bucket.download_encrypted_chunk(
        exchange=exchange,
        interval=interval,
        chunk_idx=chunk_idx,
        fernet_key=fernet_key,
    )
    if exists_on_bucket and existing_df is not None and not existing_df.empty:
        preserved_events: dict[str, dict[tuple[str, int], Any]] = {}
        if new_symbol_counts:
            sym_filter = existing_df["symbol"].isin(new_symbol_counts)
            for ev_col in EVENT_COLUMNS:
                if ev_col in existing_df.columns and ev_col in new_df.columns:
                    ev_mask = sym_filter & existing_df[ev_col].notna()
                    if ev_mask.any():
                        sub_ev = existing_df.loc[ev_mask, ["symbol", "time", ev_col]]
                        lookup: dict[tuple[str, int], Any] = {}
                        for s_val, t_val, e_val in zip(sub_ev["symbol"], sub_ev["time"], sub_ev[ev_col]):
                            if isinstance(e_val, (list, tuple, np.ndarray)):
                                e_val = _sanitize_event_tuple(list(e_val))
                            lookup[(str(s_val), int(t_val))] = e_val
                        preserved_events[ev_col] = lookup

        combined_df = pd.concat([existing_df, new_df], ignore_index=True)
        combined_df.drop_duplicates(subset=["symbol", "time"], keep="last", inplace=True)
        combined_df.sort_values(by=["symbol", "time"], inplace=True)
        combined_df.reset_index(drop=True, inplace=True)

        if preserved_events:
            sym_loc = combined_df.columns.get_loc("symbol")
            time_loc = combined_df.columns.get_loc("time")
            for ev_col, ev_lookup in preserved_events.items():
                if not ev_lookup:
                    continue
                target_syms = {k[0] for k in ev_lookup}
                target_times = {k[1] for k in ev_lookup}
                cand_mask = (
                    combined_df[ev_col].isna()
                    & combined_df["time"].isin(target_times)
                    & combined_df["symbol"].isin(target_syms)
                )
                if cand_mask.any():
                    col_loc = combined_df.columns.get_loc(ev_col)
                    for row_idx in np.flatnonzero(cand_mask.to_numpy()):
                        key_pair = (
                            str(combined_df.iat[row_idx, sym_loc]),
                            int(combined_df.iat[row_idx, time_loc]),
                        )
                        if key_pair in ev_lookup:
                            combined_df.iat[row_idx, col_loc] = ev_lookup[key_pair]
    else:
        combined_df = new_df.drop_duplicates(subset=["symbol", "time"], keep="last")
        combined_df.sort_values(by=["symbol", "time"], inplace=True)
        combined_df.reset_index(drop=True, inplace=True)

    return encrypt_dataframe_parquet(combined_df, fernet_key), new_symbol_counts


def _execute_single_chunk_task(
    bucket: BucketClient,
    task: dict[str, Any],
    run_tag: str,
    fetch_full_history: bool,
    study_scripts: dict[str, str],
    jwt_manager: JWTManager,
    token_coordinator: TokenCoordinator,
    has_ultimate: bool,
    ultimate_jwt: str | None,
    ult_session: str,
    ult_sign: str,
    fernet_key: bytes,
    stop_requested_fn,
) -> tuple[str, list[tuple[bytes, str]], dict[str, dict[str, str]], int, int]:
    """
    Run Stage 1 + Stage 2 (with Pass 2 heal sweep on `E4`/`E7`) for a single claimed chunk.
    Returns `(outcome, parquet_uploads, chunk_statuses, missing_tasks, total_tasks)`
    where `outcome` is `"OK"`, `"AUTH_FAILED"`, `"RATE_LIMITED"`, or `"INTERRUPTED"`.
    """
    exchange = str(task["exchange"])
    chunk_idx = int(task["chunk_idx"])
    chunk_syms: list[str] = list(task["symbols"])
    manifest_known_intra: dict[str, bool] = {
        str(k): bool(v) for k, v in (task.get("known_intraday") or {}).items()
    }
    futures_set: set[str] = set(task.get("futures_symbols") or [])

    # Resume any previously saved partial shard for this chunk
    chunk_statuses: dict[str, dict[str, str]] = load_chunk_delta_shard(bucket, run_tag, exchange, chunk_idx)
    completed_pairs: set[tuple[str, str]] = set()
    failed_1d_symbols: set[str] = set()
    known_intraday = dict(manifest_known_intra)

    for sym in chunk_syms:
        tf_map = chunk_statuses.setdefault(sym, {})
        st_1d = tf_map.get(STAGE1_INTERVAL, "")
        if st_1d not in DEFINITIVE_DONE_STATUSES:
            tf_map.clear()
            continue
        if st_1d in (STATUS_ERR_SYMBOL, STATUS_ERR_EMPTY, STATUS_ERR_PERMISSION):
            failed_1d_symbols.add(sym)
            for iv in ALL_INTERVALS:
                tf_map[iv] = st_1d
                completed_pairs.add((sym, iv))
            continue
        completed_pairs.add((sym, STAGE1_INTERVAL))
        for iv in ALL_INTERVALS:
            if iv != STAGE1_INTERVAL and tf_map.get(iv, "") in DEFINITIVE_DONE_STATUSES:
                completed_pairs.add((sym, iv))
                if iv in INTRADAY_INTERVALS:
                    if tf_map[iv] == STATUS_OK:
                        known_intraday[sym] = True
                    elif tf_map[iv] == STATUS_SKIPPED_NO_INTRADAY and sym not in futures_set:
                        known_intraday[sym] = False

    parquet_by_path: dict[str, bytes] = {}
    total_chunk_tasks = len(chunk_syms) * len(ALL_INTERVALS)

    for pass_num in (1, 2):
        if stop_requested_fn():
            return "INTERRUPTED", list((v, k) for k, v in parquet_by_path.items()), chunk_statuses, 0, total_chunk_tasks

        if len(completed_pairs) >= total_chunk_tasks:
            break

        if pass_num == 2:
            print(
                f"    [{exchange} #{chunk_idx}] Running Pass 2 heal sweep for "
                f"{total_chunk_tasks - len(completed_pairs)} remaining task(s)...",
                flush=True,
            )
            try:
                token_coordinator.acquire_jwt(is_ultimate=False, force_refresh=True)
                if has_ultimate:
                    token_coordinator.acquire_jwt(is_ultimate=True, force_refresh=True)
            except TVAuthError:
                return "AUTH_FAILED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks

        ctx = ChunkExecutionContext(
            fetch_full_history=bool(fetch_full_history),
            study_scripts=study_scripts,
            jwt_manager=jwt_manager,
            has_ultimate=has_ultimate,
            ultimate_jwt=token_coordinator._current_ult_jwt or ultimate_jwt,
            ult_sessionid=ult_session,
            ult_sessionid_sign=ult_sign,
            token_coordinator=token_coordinator,
        )
        for sym in chunk_syms:
            if sym in failed_1d_symbols:
                ctx.symbol_metadata[sym] = {"has_intraday": False, "has_adjustment": False, "symbol_error": True}
            elif sym in known_intraday:
                ctx.symbol_metadata[sym] = {"has_intraday": known_intraday[sym], "has_adjustment": False, "symbol_error": False}

        # Stage 1: 1D + Universal Studies
        tasks_1d = [
            TaskItem(symbol=sym, interval=STAGE1_INTERVAL, is_futures=(sym in futures_set))
            for sym in chunk_syms
            if sym not in failed_1d_symbols
            and any((sym, iv) not in completed_pairs for iv in ALL_INTERVALS)
        ]
        if tasks_1d:
            print(f"    [Stage 1] {exchange} [{chunk_idx}]: Scanning 1D + all studies for {len(tasks_1d)} symbols...", flush=True)
            run_task_batch_with_retries(
                tasks=tasks_1d,
                ctx=ctx,
                total_workers=TOTAL_WORKERS,
                ultimate_workers=ULTIMATE_POOL_WORKERS,
            )

        if ctx.auth_failed_event.is_set():
            return "AUTH_FAILED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks
        if ctx.abort_event.is_set():
            return "RATE_LIMITED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks
        if stop_requested_fn():
            return "INTERRUPTED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks

        transient_1d_syms = {
            sym
            for sym, iv, err_code, _ in ctx.failure_logs
            if iv == STAGE1_INTERVAL and err_code in (STATUS_ERR_TRANSIENT, STATUS_ERR_SERIES)
        }

        # Stage 2: 1W, 1M + eligible intraday (1, 5, 15, 60, 240)
        tasks_stage2: list[TaskItem] = []
        intraday_skipped_syms: list[str] = []

        for sym in chunk_syms:
            if sym in transient_1d_syms and (sym, STAGE1_INTERVAL) not in completed_pairs:
                continue
            if sym not in ctx.symbol_metadata and (sym, STAGE1_INTERVAL) not in completed_pairs:
                continue
            meta = ctx.symbol_metadata.get(sym, {})
            if sym in failed_1d_symbols or (meta.get("symbol_error", False) and (sym, STAGE1_INTERVAL) not in completed_pairs):
                continue

            for macro_iv in STAGE2_MACRO_INTERVALS:
                if (sym, macro_iv) not in completed_pairs:
                    tasks_stage2.append(TaskItem(symbol=sym, interval=macro_iv, is_futures=(sym in futures_set)))

            # Futures ALWAYS remain intraday-eligible unless symbol_resolved explicitly reported has_intraday=False
            default_intra = True if sym in futures_set else known_intraday.get(sym, True)
            has_intra = bool(meta.get("has_intraday", default_intra))
            if has_intra:
                for intra_iv in INTRADAY_INTERVALS:
                    if (sym, intra_iv) not in completed_pairs:
                        tasks_stage2.append(TaskItem(symbol=sym, interval=intra_iv, is_futures=(sym in futures_set)))
            else:
                if any((sym, intra_iv) not in completed_pairs for intra_iv in INTRADAY_INTERVALS):
                    intraday_skipped_syms.append(sym)

        if tasks_stage2:
            print(f"    [Stage 2] {exchange} [{chunk_idx}]: Running {len(tasks_stage2)} tasks (1W, 1M + intraday)...", flush=True)
            run_task_batch_with_retries(
                tasks=tasks_stage2,
                ctx=ctx,
                total_workers=TOTAL_WORKERS,
                ultimate_workers=ULTIMATE_POOL_WORKERS,
            )

        if ctx.auth_failed_event.is_set():
            return "AUTH_FAILED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks
        if ctx.abort_event.is_set():
            return "RATE_LIMITED", [], chunk_statuses, total_chunk_tasks - len(completed_pairs), total_chunk_tasks

        # Merge & encrypt Parquet intervals
        for interval in ALL_INTERVALS:
            dfs = ctx.chunk_dfs.pop(interval, [])
            if not dfs:
                continue
            enc_bytes, sym_counts = _merge_and_encrypt_interval_chunk(
                bucket=bucket,
                exchange=exchange,
                interval=interval,
                chunk_idx=chunk_idx,
                new_rows=dfs,
                fernet_key=fernet_key,
            )
            del dfs
            gc.collect()

            remote_chunk_path = get_chunk_bucket_path(exchange, interval, chunk_idx)
            parquet_by_path[remote_chunk_path] = enc_bytes
            for sym_name in sym_counts:
                chunk_statuses.setdefault(sym_name, {})[interval] = STATUS_OK
                completed_pairs.add((sym_name, interval))

        for sym_name in intraday_skipped_syms:
            for intra_iv in INTRADAY_INTERVALS:
                chunk_statuses.setdefault(sym_name, {})[intra_iv] = STATUS_SKIPPED_NO_INTRADAY
                completed_pairs.add((sym_name, intra_iv))

        for sym, iv, err_code, _ in ctx.failure_logs:
            if (sym, iv) in completed_pairs:
                continue
            if err_code in (STATUS_ERR_SYMBOL, STATUS_ERR_EMPTY, STATUS_ERR_PERMISSION, STATUS_SKIPPED_NO_INTRADAY):
                chunk_statuses.setdefault(sym, {})[iv] = err_code
                completed_pairs.add((sym, iv))
                if iv == STAGE1_INTERVAL and err_code in (STATUS_ERR_SYMBOL, STATUS_ERR_EMPTY, STATUS_ERR_PERMISSION):
                    failed_1d_symbols.add(sym)
                    for dead_iv in ALL_INTERVALS:
                        if (sym, dead_iv) not in completed_pairs:
                            chunk_statuses.setdefault(sym, {})[dead_iv] = err_code
                            completed_pairs.add((sym, dead_iv))
            else:
                chunk_statuses.setdefault(sym, {})[iv] = err_code

    missing_cnt = max(0, total_chunk_tasks - len(completed_pairs))
    parquet_uploads = [(blob, rpath) for rpath, blob in parquet_by_path.items()]
    return "OK", parquet_uploads, chunk_statuses, missing_cnt, total_chunk_tasks


def run_node_pipeline(
    notebook_id: int,
    fetch_full_history: bool = True,
    run_tag: str | None = None,
    max_chunks: int | None = None,
    cookie_mode: str | None = None,
) -> int:
    """
    Execute the dynamic work-stealing scraping loop for Worker Node `notebook_id` (`0..19`).
    """
    if cookie_mode is not None:
        norm_mode = cookie_mode.strip().lower()
        if norm_mode not in (COOKIE_MODE_FLEX, COOKIE_MODE_FREE):
            raise ValueError(f"Unsupported cookie_mode={cookie_mode!r}; expected 'flex' or 'free'.")
        effective_cookie_mode = norm_mode
    elif (run_tag and run_tag.strip().upper().startswith("WEEK_")) or not fetch_full_history:
        effective_cookie_mode = COOKIE_MODE_FREE
    else:
        effective_cookie_mode = COOKIE_MODE_FLEX

    use_flex_cookie = effective_cookie_mode == COOKIE_MODE_FLEX
    effective_run_tag = (run_tag or ("INITIAL" if use_flex_cookie else compute_weekly_run_tag())).strip()
    year = resolve_year_from_run_tag(effective_run_tag)

    data_password = os.environ.get("DATA_PASSWORD", "").strip()
    if not data_password:
        print("[Pipeline] CRITICAL: DATA_PASSWORD environment variable is not set.", flush=True)
        return EXIT_ERROR

    fernet_key = derive_key(data_password)
    bucket = BucketClient()

    # 1. Authenticate node Free JWT
    try:
        jwt_manager = JWTManager(
            notebook_id=notebook_id,
            bucket=bucket,
            data_password=data_password,
        )
        jwt_manager.get_jwt(force_refresh=False)
    except TVAuthError as auth_exc:
        print(f"[Pipeline] {auth_exc}", flush=True)
        return EXIT_AUTH_FAILED

    # 2. Optional Ultimate cookie verification on INITIAL (`(8, flex)`)
    has_ultimate = False
    ultimate_jwt: str | None = None
    ult_session = ""
    ult_sign = ""
    if use_flex_cookie:
        ult_session = os.environ.get("TV_ULTIMATE_SESSIONID", "").strip()
        ult_sign = os.environ.get("TV_ULTIMATE_SESSIONID_SIGN", "").strip()
        if ult_session:
            valid_u, u_jwt, tier = verify_cookie_tier(ult_session, ult_sign)
            if valid_u and tier == "Ultimate" and u_jwt:
                has_ultimate = True
                ultimate_jwt = u_jwt
                print("[Pipeline] Initial job (8, flex): Verified Ultimate cookie active!", flush=True)

    token_coordinator = TokenCoordinator(
        jwt_manager=jwt_manager,
        has_ultimate=has_ultimate,
        ultimate_jwt=ultimate_jwt,
        ult_sessionid=ult_session,
        ult_sessionid_sign=ult_sign,
    )
    study_scripts = resolve_live_study_descriptors(
        token_coordinator.acquire_jwt(is_ultimate=has_ultimate)
    )

    # 3. Connect to Dynamic Work-Stealing Queue (`control/queue/{run_tag}/manifest.json`)
    queue_coord = DynamicTaskQueue(bucket=bucket, run_tag=effective_run_tag)
    manifest = queue_coord.load_manifest()
    total_manifest_tasks = int(manifest.get("total_tasks", 0))

    print(
        f"=================================================================\n"
        f" [TDV v2 DYNAMIC WORKER] Node {notebook_id} | Run: {effective_run_tag}\n"
        f" Bucket: {bucket.bucket_id} | Global Queue Tasks: {total_manifest_tasks}\n"
        f"=================================================================",
        flush=True,
    )
    if total_manifest_tasks == 0:
        return EXIT_OK

    stop_requested = False
    active_claim_holder: list[str | None] = [None]

    def _on_sigterm(signum: int, _frame: object) -> None:
        nonlocal stop_requested
        print(f"[Pipeline] Node {notebook_id} received signal {signum}; releasing active lease cleanly...", flush=True)
        stop_requested = True

    signal.signal(signal.SIGTERM, _on_sigterm)
    signal.signal(signal.SIGINT, _on_sigterm)

    staging_root = get_staging_root() / f"node_{notebook_id}_{effective_run_tag}"
    staging_root.mkdir(parents=True, exist_ok=True)

    chunks_processed = 0
    is_first_claim = True
    in_flight_wait_cycles = 0

    try:
        while not stop_requested:
            if max_chunks is not None and chunks_processed >= max_chunks:
                print(f"[Pipeline] Reached --max-chunks={max_chunks}. Exiting cleanly.", flush=True)
                break

            task, claim_path, all_done = queue_coord.claim_next_task(
                manifest=manifest,
                node_id=notebook_id,
                is_first_claim=is_first_claim,
                total_nodes=TOTAL_NOTEBOOKS,
            )
            is_first_claim = False

            if all_done:
                print(f"[Pipeline] Global queue for {effective_run_tag} is 100% DONE!", flush=True)
                flush_all_pending_log_deltas(bucket=bucket, run_tag=effective_run_tag, year=year, node_id=notebook_id)
                break

            if task is None or claim_path is None:
                # All remaining tasks are currently leased by sibling nodes; wait briefly in case a lease releases
                in_flight_wait_cycles += 1
                if in_flight_wait_cycles > 20:  # ~10 minutes idle at tail -> exit cleanly so slot frees
                    print("[Pipeline] Only sibling in-flight tail chunks remain; exiting idle worker cleanly.", flush=True)
                    break
                time.sleep(30.0)
                continue

            in_flight_wait_cycles = 0
            active_claim_holder[0] = claim_path
            tid = str(task["task_id"])
            ex = str(task["exchange"])
            c_idx = int(task["chunk_idx"])
            active_ex_chunks = int(task.get("active_exchange_chunks", 1))

            print(
                f"\n--> [Node {notebook_id}] Claimed task {tid} ({ex} [{c_idx}], "
                f"{len(task['symbols'])} symbols, est_cost={task.get('est_cost')})",
                flush=True,
            )

            heartbeat = LeaseHeartbeat(
                bucket=bucket,
                claim_path=claim_path,
                node_id=notebook_id,
                task_id=tid,
            )
            heartbeat.start()
            try:
                outcome, parquet_uploads, chunk_statuses, missing_cnt, total_cnt = _execute_single_chunk_task(
                    bucket=bucket,
                    task=task,
                    run_tag=effective_run_tag,
                    fetch_full_history=fetch_full_history,
                    study_scripts=study_scripts,
                    jwt_manager=jwt_manager,
                    token_coordinator=token_coordinator,
                    has_ultimate=has_ultimate,
                    ultimate_jwt=ultimate_jwt,
                    ult_session=ult_session,
                    ult_sign=ult_sign,
                    fernet_key=fernet_key,
                    stop_requested_fn=lambda: stop_requested,
                )
            finally:
                heartbeat.stop()

            if outcome == "AUTH_FAILED":
                queue_coord.release_claim(claim_path)
                active_claim_holder[0] = None
                return EXIT_AUTH_FAILED

            if outcome in ("RATE_LIMITED", "INTERRUPTED"):
                # Save partial shard + partial Parquet (if any) and release claim so another healthy node heals!
                partial_adds = list(parquet_uploads)
                if chunk_statuses:
                    delta_bytes = serialize_chunk_delta_shard(effective_run_tag, ex, c_idx, notebook_id, chunk_statuses)
                    partial_adds.append((delta_bytes, get_log_delta_bucket_path(effective_run_tag, ex, c_idx)))
                bucket.upload_files_batch(add_files=partial_adds, delete_paths=[claim_path])
                active_claim_holder[0] = None
                return EXIT_RATE_LIMITED if outcome == "RATE_LIMITED" else EXIT_OK

            # Pre-commit Lease Fencing Check!
            if not queue_coord.verify_fencing_before_commit(tid, claim_path, notebook_id):
                print(f"    [Fencing] Lease for task {tid} was stolen while stalled; dropping stale commit.", flush=True)
                active_claim_holder[0] = None
                continue

            miss_pct = (missing_cnt / total_cnt * 100.0) if total_cnt > 0 else 0.0
            delta_path = get_log_delta_bucket_path(effective_run_tag, ex, c_idx)
            delta_bytes = serialize_chunk_delta_shard(effective_run_tag, ex, c_idx, notebook_id, chunk_statuses)

            if miss_pct > MAX_ALLOWED_MISSING_RATE_PCT:
                # Check retry attempt counter on this chunk
                att_prefix = f"{get_queue_prefix(effective_run_tag)}/attempts/{tid}_"
                prior_attempts = len(bucket.list_files_meta(prefix=att_prefix, recursive=False))
                if prior_attempts + 1 < MAX_CHUNK_ATTEMPTS:
                    att_marker = f"{att_prefix}{prior_attempts + 1}_node_{notebook_id:02d}.json"
                    print(
                        f"    [Heal Handoff] {ex} [{c_idx}] has {miss_pct:.2f}% missing (> {MAX_ALLOWED_MISSING_RATE_PCT}%); "
                        f"saving partial progress and releasing lease for heal attempt {prior_attempts + 2}/{MAX_CHUNK_ATTEMPTS}.",
                        flush=True,
                    )
                    bucket.upload_files_batch(
                        add_files=[*parquet_uploads, (delta_bytes, delta_path), (b"{}", att_marker)],
                        delete_paths=[claim_path],
                    )
                    active_claim_holder[0] = None
                    continue

            # Atomic Commit: Parquet chunks + disjoint `log_deltas` shard + `done/{tid}.json` + delete `claim_path`!
            done_path = f"{get_queue_prefix(effective_run_tag)}/done/{tid}.json"
            done_payload = json.dumps(
                {
                    "task_id": tid,
                    "exchange": ex,
                    "chunk_idx": c_idx,
                    "node_id": notebook_id,
                    "missing_tasks": missing_cnt,
                    "total_tasks": total_cnt,
                    "missing_rate_pct": round(miss_pct, 4),
                    "completed_at": datetime.now(timezone.utc).isoformat(),
                },
                sort_keys=True,
            ).encode("utf-8")

            bucket.upload_files_batch(
                add_files=[*parquet_uploads, (delta_bytes, delta_path), (done_payload, done_path)],
                delete_paths=[claim_path],
            )
            active_claim_holder[0] = None
            chunks_processed += 1

            # Check if all active chunks of `ex` now have delta shards -> compact `log/{ex}_{year}.csv`!
            ex_delta_prefix = get_log_delta_exchange_prefix(effective_run_tag, ex)
            ready_shards = [
                m for m in bucket.list_files_meta(prefix=ex_delta_prefix, recursive=False)
                if m.path.endswith(".json")
            ]
            if len(ready_shards) >= active_ex_chunks:
                compacted = compact_exchange_log(
                    bucket=bucket,
                    run_tag=effective_run_tag,
                    year=year,
                    exchange=ex,
                    node_id=notebook_id,
                    delete_shards=True,
                )
                if compacted:
                    print(f"    [Log Compacted] Finalized log/{ex}_{year}.csv ({len(ready_shards)} shard(s)).", flush=True)
    finally:
        if active_claim_holder[0]:
            queue_coord.release_claim(active_claim_holder[0])
        shutil.rmtree(staging_root, ignore_errors=True)

    return EXIT_OK
