"""
Zero-Collision Shared Per-Exchange CSV Logger (`log/{EXCHANGE}_{yyyy}.csv`)
& Weekly Discovery Audit Logger (`log/discovery_{yyyy}.csv`).

How 20 concurrent nodes write to a single shared `log/{EXCHANGE}_{yyyy}.csv`
without race conditions or lost rows:
1. Phase 0 pre-initializes/adds the `run_tag` column across all `log/{EXCHANGE}_{yyyy}.csv`
   files sorted permanently by `(chunk_idx, root_slot, contract_seq, timeframe)`
   and pre-fills non-scraped lifecycle statuses (`P1`, `F1`, `D1`, `E6`).
2. During scraping, each worker commits its disjoint chunk status shard
   `control/log_deltas/{run_tag}/{EXCHANGE}/chunk_{chunk_idx:04d}.json` (`~25 KB`)
   atomically alongside `.parquet.enc` and `done/{task_id}.json`.
3. Once all active chunks of `{EXCHANGE}` have shards (or during final run sweep),
   strictly ONE node wins `control/log_locks/{run_tag}/{EXCHANGE}__node_{id:02d}.json`,
   merges all shards into `log/{EXCHANGE}_{yyyy}.csv`, and deletes consumed shards.
"""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any

import pandas as pd

from tdv.bucket import BucketClient
from tdv.config import (
    ALL_INTERVALS,
    LIFECYCLE_TO_LOG_STATUS,
    QUEUE_ACQUIRE_BARRIER_SECONDS,
    STATUS_NULL,
    format_chunk_label,
    get_discovery_yearly_log_bucket_path,
    get_exchange_yearly_log_bucket_path,
    get_log_delta_bucket_path,
    get_log_delta_exchange_prefix,
    get_log_lock_prefix,
)

DISCOVERY_LOG_HEADERS = [
    "run_tag",
    "timestamp_utc",
    "symbol",
    "exchange",
    "chunk",
    "event",
    "old_state",
    "new_state",
    "reason",
]


def parse_exchange_log_csv(
    csv_text: str,
) -> tuple[list[str], dict[tuple[str, str], dict[str, str]]]:
    """
    Parse an existing `log/{EXCHANGE}_{yyyy}.csv` into `(run_columns, status_map)`
    where `status_map[(symbol, timeframe)] = {run_col: status_str}`.
    """
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if not header or len(header) < 3:
        return ["INITIAL"], {}

    run_cols = [c.strip() for c in header[3:] if c.strip()]
    if not run_cols:
        run_cols = ["INITIAL"]

    status_map: dict[tuple[str, str], dict[str, str]] = {}
    for row in reader:
        if len(row) < 3:
            continue
        sym = row[0].strip()
        tf = row[1].strip()
        if not sym or not tf:
            continue
        cell = status_map.setdefault((sym, tf), {})
        for idx, col_name in enumerate(run_cols):
            pos = 3 + idx
            if pos < len(row):
                val = row[pos].strip()
                if val and val.lower() != "null":
                    cell[col_name] = val
    return run_cols, status_map


def render_exchange_log_csv_bytes(
    exchange_catalog_df: pd.DataFrame,
    run_columns: list[str],
    status_map: dict[tuple[str, str], dict[str, str]],
    active_run_tag: str,
) -> bytes:
    """
    Serialize `log/{EXCHANGE}_{yyyy}.csv` ordered deterministically by
    `(chunk_idx, root_slot, contract_seq)` x `ALL_INTERVALS`.
    """
    cols = list(run_columns)
    if "INITIAL" not in cols:
        cols.insert(0, "INITIAL")
    if active_run_tag not in cols:
        cols.append(active_run_tag)

    ordered = exchange_catalog_df.sort_values(
        by=["chunk_idx", "root_slot", "contract_seq"],
        kind="mergesort",
    )

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(["symbol", "timeframe", "chunk", *cols])

    for rec in ordered.itertuples(index=False):
        fsym = str(rec.full_symbol)
        ex = str(rec.exchange)
        c_label = format_chunk_label(ex, int(rec.chunk_idx))
        lifecycle = str(rec.lifecycle)
        auto_status = LIFECYCLE_TO_LOG_STATUS.get(lifecycle, STATUS_NULL)

        for tf in ALL_INTERVALS:
            cell = status_map.get((fsym, tf), {})
            row_vals: list[str] = []
            for c_name in cols:
                existing_val = cell.get(c_name, STATUS_NULL)
                if c_name == active_run_tag and not existing_val and auto_status:
                    row_vals.append(auto_status)
                else:
                    row_vals.append(existing_val)
            writer.writerow([fsym, tf, c_label, *row_vals])

    return buf.getvalue().encode("utf-8")


def initialize_exchange_logs_for_run(
    bucket: BucketClient,
    catalog_df: pd.DataFrame,
    run_tag: str,
    year: int,
    batch_size: int = 50,
) -> int:
    """
    Initialize or append `run_tag` column across all per-exchange `log/{EXCHANGE}_{year}.csv`
    files present in `catalog_df` (handling automatic `year - 1` `INITIAL` baseline carry-over).
    Uploads in batches of `batch_size` files. Returns number of exchange CSVs updated.
    """
    if catalog_df.empty:
        return 0

    exchanges = sorted(catalog_df["exchange"].unique().tolist())
    existing_log_paths = bucket.list_paths(prefix="log", recursive=False)

    cur_paths_to_fetch: list[str] = []
    prev_paths_to_fetch: list[str] = []
    for ex in exchanges:
        cur_p = get_exchange_yearly_log_bucket_path(ex, year)
        prev_p = get_exchange_yearly_log_bucket_path(ex, year - 1)
        if cur_p in existing_log_paths:
            cur_paths_to_fetch.append(cur_p)
        elif prev_p in existing_log_paths:
            prev_paths_to_fetch.append(prev_p)

    downloaded_cur = bucket.download_many_bytes(cur_paths_to_fetch) if cur_paths_to_fetch else {}
    downloaded_prev = bucket.download_many_bytes(prev_paths_to_fetch) if prev_paths_to_fetch else {}

    pending_uploads: list[tuple[bytes, str]] = []
    updated_count = 0

    for ex, grp in catalog_df.groupby("exchange", sort=True):
        ex_str = str(ex)
        cur_p = get_exchange_yearly_log_bucket_path(ex_str, year)
        prev_p = get_exchange_yearly_log_bucket_path(ex_str, year - 1)

        if cur_p in downloaded_cur:
            run_cols, status_map = parse_exchange_log_csv(downloaded_cur[cur_p].decode("utf-8"))
        elif prev_p in downloaded_prev:
            # Year rollover: carry over ONLY `INITIAL` column from `year - 1`
            _, old_map = parse_exchange_log_csv(downloaded_prev[prev_p].decode("utf-8"))
            run_cols = ["INITIAL"]
            status_map = {
                k: {"INITIAL": v["INITIAL"]}
                for k, v in old_map.items()
                if "INITIAL" in v
            }
        else:
            run_cols, status_map = ["INITIAL"], {}

        csv_bytes = render_exchange_log_csv_bytes(
            exchange_catalog_df=grp,
            run_columns=run_cols,
            status_map=status_map,
            active_run_tag=run_tag,
        )
        pending_uploads.append((csv_bytes, cur_p))
        updated_count += 1

        if len(pending_uploads) >= batch_size:
            bucket.upload_files_batch(pending_uploads)
            pending_uploads.clear()

    if pending_uploads:
        bucket.upload_files_batch(pending_uploads)

    return updated_count


def append_discovery_audit_log(
    bucket: BucketClient,
    events: list[dict[str, str]],
    year: int,
) -> None:
    """Append discovery lifecycle events to `log/discovery_{year}.csv`."""
    if not events:
        return
    remote_path = get_discovery_yearly_log_bucket_path(year)
    raw_existing = bucket.download_bytes(remote_path, must_exist=False)

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    if raw_existing:
        existing_text = raw_existing.decode("utf-8")
        buf.write(existing_text)
        if not existing_text.endswith("\n"):
            buf.write("\n")
    else:
        writer.writerow(DISCOVERY_LOG_HEADERS)

    for ev in events:
        writer.writerow([ev.get(col, "") for col in DISCOVERY_LOG_HEADERS])

    bucket.upload_bytes(remote_path, buf.getvalue().encode("utf-8"))


def load_chunk_delta_shard(
    bucket: BucketClient,
    run_tag: str,
    exchange: str,
    chunk_idx: int,
) -> dict[str, dict[str, str]]:
    """Load any previously saved partial/completed chunk status shard for resume/heal."""
    remote_path = get_log_delta_bucket_path(run_tag, exchange, chunk_idx)
    raw = bucket.download_bytes(remote_path, must_exist=False)
    if raw is None:
        return {}
    try:
        obj = json.loads(raw.decode("utf-8"))
        statuses = obj.get("statuses", {})
        return statuses if isinstance(statuses, dict) else {}
    except Exception:
        return {}


def serialize_chunk_delta_shard(
    run_tag: str,
    exchange: str,
    chunk_idx: int,
    node_id: int,
    statuses: dict[str, dict[str, str]],
) -> bytes:
    payload = {
        "run_tag": run_tag,
        "exchange": exchange,
        "chunk_idx": int(chunk_idx),
        "node_id": int(node_id),
        "statuses": statuses,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def compact_exchange_log(
    bucket: BucketClient,
    run_tag: str,
    year: int,
    exchange: str,
    node_id: int,
    delete_shards: bool = True,
    barrier_seconds: float = QUEUE_ACQUIRE_BARRIER_SECONDS,
) -> bool:
    """
    Mutex-guarded single-writer compaction of `control/log_deltas/{run_tag}/{exchange}/chunk_*.json`
    into `log/{exchange}_{year}.csv`.
    """
    lock_prefix = get_log_lock_prefix(run_tag, exchange)
    lock_path = bucket.acquire_disjoint_mutex(
        lock_prefix=lock_prefix,
        node_id=int(node_id),
        barrier_seconds=barrier_seconds,
        lease_ttl_seconds=300.0,
    )
    if lock_path is None:
        return False

    try:
        delta_prefix = get_log_delta_exchange_prefix(run_tag, exchange)
        shard_metas = sorted(
            [m for m in bucket.list_files_meta(prefix=delta_prefix, recursive=False) if m.path.endswith(".json")],
            key=lambda x: x.path,
        )
        if not shard_metas:
            bucket.delete_paths([lock_path])
            return False

        shard_paths = [m.path for m in shard_metas]
        shard_blobs = bucket.download_many_bytes(shard_paths)

        merged_updates: dict[tuple[str, str], str] = {}
        for sp in shard_paths:
            raw = shard_blobs.get(sp)
            if not raw:
                continue
            obj = json.loads(raw.decode("utf-8"))
            for sym, tf_map in (obj.get("statuses") or {}).items():
                if isinstance(tf_map, dict):
                    for tf, st_val in tf_map.items():
                        if st_val:
                            merged_updates[(str(sym), str(tf))] = str(st_val)

        csv_path = get_exchange_yearly_log_bucket_path(exchange, year)
        raw_csv = bucket.download_bytes(csv_path, must_exist=False)
        if raw_csv is None:
            bucket.delete_paths([lock_path])
            return False

        reader = csv.reader(io.StringIO(raw_csv.decode("utf-8")))
        header = next(reader, None)
        if not header or len(header) < 3:
            bucket.delete_paths([lock_path])
            return False

        if run_tag not in header:
            header = [*header, run_tag]
        run_col_idx = header.index(run_tag)

        out_buf = io.StringIO()
        writer = csv.writer(out_buf, lineterminator="\n")
        writer.writerow(header)
        for row in reader:
            if len(row) <= run_col_idx:
                row.extend([""] * (run_col_idx + 1 - len(row)))
            key = (row[0].strip(), row[1].strip())
            if key in merged_updates:
                row[run_col_idx] = merged_updates[key]
            writer.writerow(row)

        deletes = ([*shard_paths, lock_path]) if delete_shards else [lock_path]
        bucket.upload_files_batch(
            add_files=[(out_buf.getvalue().encode("utf-8"), csv_path)],
            delete_paths=deletes,
        )
        return True
    except Exception:
        try:
            bucket.delete_paths([lock_path])
        except Exception:
            pass
        raise


def flush_all_pending_log_deltas(
    bucket: BucketClient,
    run_tag: str,
    year: int,
    node_id: int = 99,
    barrier_seconds: float = QUEUE_ACQUIRE_BARRIER_SECONDS,
) -> list[str]:
    """
    Sweep `control/log_deltas/{run_tag}/` and compact any remaining exchange delta shards
    into their respective `log/{EXCHANGE}_{year}.csv` files.
    """
    root_prefix = f"control/log_deltas/{run_tag.strip()}"
    metas = bucket.list_files_meta(prefix=root_prefix, recursive=True)
    pending_exchanges: set[str] = set()
    for m in metas:
        if not m.path.endswith(".json"):
            continue
        # Path format: control/log_deltas/{run_tag}/{EXCHANGE}/chunk_XXXX.json
        parts = Path(m.path).parts
        if len(parts) >= 5:
            pending_exchanges.add(parts[3])

    compacted: list[str] = []
    for ex in sorted(pending_exchanges):
        if compact_exchange_log(
            bucket=bucket,
            run_tag=run_tag,
            year=year,
            exchange=ex,
            node_id=node_id,
            delete_shards=True,
            barrier_seconds=barrier_seconds,
        ):
            compacted.append(ex)
    return compacted


def collect_run_statuses_from_exchange_logs(
    bucket: BucketClient,
    exchanges: list[str],
    run_tag: str,
    year: int,
) -> dict[str, dict[str, str]]:
    """
    Read the `run_tag` column across `log/{EXCHANGE}_{year}.csv` files to fold completed
    scrape statuses back into `universe/catalog.parquet.enc`.
    """
    existing = bucket.list_paths(prefix="log", recursive=False)
    targets = [
        get_exchange_yearly_log_bucket_path(ex, year)
        for ex in exchanges
        if get_exchange_yearly_log_bucket_path(ex, year) in existing
    ]
    blobs = bucket.download_many_bytes(targets)
    out: dict[str, dict[str, str]] = {}
    for _, raw in blobs.items():
        reader = csv.reader(io.StringIO(raw.decode("utf-8")))
        header = next(reader, None)
        if not header or run_tag not in header:
            continue
        col_idx = header.index(run_tag)
        for row in reader:
            if len(row) > col_idx and row[0] and row[1]:
                val = row[col_idx].strip()
                if val:
                    out.setdefault(row[0].strip(), {})[row[1].strip()] = val
    return out
