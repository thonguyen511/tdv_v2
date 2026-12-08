"""
`map.json`-Free Dynamic Work-Stealing Chunk Queue (`tdv/task_queue.py`).

Features:
1. Tiered Exchange-Contiguous LPT Ordering (`control/queue/{run_tag}/manifest.json`):
   - Places heavy multi-chunk exchanges at the front of the queue and tiny `< 200`-symbol
     fast exchanges at the tail so all 20 nodes finish within ~1 minute of each other.
   - Keeps chunks of the same exchange contiguous (`EXCHANGE [1..M]`) so per-exchange
     shared logs (`log/{EXCHANGE}_{yyyy}.csv`) compact quickly as each exchange finishes.
2. Zero-Overlap Disjoint-File `(uploaded_at, node_id)` Mutex Claiming:
   - Startup stride (`Node k -> task_{k:04d}` on first claim, `0` startup contention).
   - Disjoint claim files `control/queue/{run_tag}/claims/{task_id}__node_{k:02d}.json`
     resolved via Hugging Face Hub's millisecond-precision server `uploaded_at` timestamp.
3. Crash Self-Healing (`45m` Lease TTL + `10m` Background Heartbeat + Pre-Commit Fencing).
"""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from tdv.bucket import BucketClient
from tdv.config import (
    LIFECYCLE_ACTIVE,
    QUEUE_ACQUIRE_BARRIER_SECONDS,
    QUEUE_HEARTBEAT_SECONDS,
    QUEUE_LEASE_TTL_SECONDS,
    STATUS_ERR_EMPTY,
    TOTAL_NOTEBOOKS,
    get_queue_manifest_bucket_path,
    get_queue_prefix,
)


def estimate_symbol_scrape_cost(known_intraday: int, last_1d_status: str) -> float:
    """Empirical WS scraping cost weight for LPT scheduling."""
    if last_1d_status == STATUS_ERR_EMPTY:
        return 1.2  # 1D + universal studies only (0 bars)
    if int(known_intraday) == 0:
        return 3.2  # 1D + studies + 1W + 1M
    return 8.2      # Full 8 timeframes + 1D studies


def build_queue_manifest(
    catalog_df: pd.DataFrame,
    run_tag: str,
    year: int,
) -> dict[str, Any]:
    """
    Build `control/queue/{run_tag}/manifest.json` from `catalog_df`.
    Includes every `(exchange, chunk_idx)` that has >= 1 `ACTIVE` symbol.
    """
    if catalog_df.empty:
        return {
            "run_tag": run_tag,
            "year": int(year),
            "total_tasks": 0,
            "exchange_chunk_counts": {},
            "tasks": [],
        }

    active_df = catalog_df[catalog_df["lifecycle"] == LIFECYCLE_ACTIVE].copy()
    if active_df.empty:
        return {
            "run_tag": run_tag,
            "year": int(year),
            "total_tasks": 0,
            "exchange_chunk_counts": {},
            "tasks": [],
        }

    # Group active symbols by `(exchange, chunk_idx)` preserving permanent `(root_slot, contract_seq)` order
    active_df = active_df.sort_values(
        by=["exchange", "chunk_idx", "root_slot", "contract_seq"],
        kind="mergesort",
    )

    ex_chunks: dict[str, list[dict[str, Any]]] = {}
    for (ex, c_idx), grp in active_df.groupby(["exchange", "chunk_idx"], sort=False):
        syms: list[str] = []
        known_intra_map: dict[str, bool] = {}
        futures_syms: list[str] = []
        cost = 0.0
        for row in grp.itertuples(index=False):
            fsym = str(row.full_symbol)
            syms.append(fsym)
            ki = int(row.known_intraday)
            if ki == 0:
                known_intra_map[fsym] = False
            elif ki == 1:
                known_intra_map[fsym] = True
            if str(row.asset_type).lower() == "futures":
                futures_syms.append(fsym)
            cost += estimate_symbol_scrape_cost(ki, str(row.last_1d_status or ""))

        ex_chunks.setdefault(str(ex), []).append(
            {
                "exchange": str(ex),
                "chunk_idx": int(c_idx),
                "symbols": syms,
                "known_intraday": known_intra_map,
                "futures_symbols": futures_syms,
                "est_cost": round(cost, 2),
            }
        )

    # Sort exchanges by average chunk cost DESCENDING, then total chunks DESCENDING
    ordered_exchanges = sorted(
        ex_chunks.keys(),
        key=lambda ex: (
            -sum(c["est_cost"] for c in ex_chunks[ex]) / max(1, len(ex_chunks[ex])),
            -len(ex_chunks[ex]),
            ex,
        ),
    )

    ex_active_chunk_counts = {ex: len(chunks) for ex, chunks in ex_chunks.items()}
    tasks: list[dict[str, Any]] = []
    idx = 0
    for ex in ordered_exchanges:
        chunks = sorted(ex_chunks[ex], key=lambda c: int(c["chunk_idx"]))
        for ch in chunks:
            tasks.append(
                {
                    "task_id": f"{idx:04d}",
                    "exchange": ex,
                    "chunk_idx": ch["chunk_idx"],
                    "active_exchange_chunks": ex_active_chunk_counts[ex],
                    "symbols": ch["symbols"],
                    "known_intraday": ch["known_intraday"],
                    "futures_symbols": ch["futures_symbols"],
                    "est_cost": ch["est_cost"],
                }
            )
            idx += 1

    return {
        "run_tag": run_tag,
        "year": int(year),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "total_tasks": len(tasks),
        "exchange_chunk_counts": ex_active_chunk_counts,
        "tasks": tasks,
    }


class LeaseHeartbeat:
    """Background daemon refreshing an active chunk claim file every `interval_sec`."""

    def __init__(
        self,
        bucket: BucketClient,
        claim_path: str,
        node_id: int,
        task_id: str,
        interval_sec: float = QUEUE_HEARTBEAT_SECONDS,
    ) -> None:
        self.bucket = bucket
        self.claim_path = claim_path
        self.node_id = int(node_id)
        self.task_id = task_id
        self.interval_sec = interval_sec
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(timeout=5.0)

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval_sec):
            try:
                payload = {
                    "node_id": self.node_id,
                    "task_id": self.task_id,
                    "heartbeat_at": datetime.now(timezone.utc).isoformat(),
                }
                self.bucket.upload_bytes(self.claim_path, json.dumps(payload).encode("utf-8"))
            except Exception as exc:
                print(f"[LeaseHeartbeat] Warning refreshing {self.claim_path}: {exc}", flush=True)


class DynamicTaskQueue:
    """Distributed HF-Bucket work-stealing chunk queue coordinator."""

    def __init__(
        self,
        bucket: BucketClient,
        run_tag: str,
        barrier_seconds: float = QUEUE_ACQUIRE_BARRIER_SECONDS,
        lease_ttl_seconds: float = QUEUE_LEASE_TTL_SECONDS,
    ) -> None:
        self.bucket = bucket
        self.run_tag = run_tag.strip()
        self.prefix = get_queue_prefix(self.run_tag)
        self.barrier_seconds = barrier_seconds
        self.lease_ttl_seconds = lease_ttl_seconds

    def load_manifest(self) -> dict[str, Any]:
        m_path = get_queue_manifest_bucket_path(self.run_tag)
        manifest = self.bucket.read_json(m_path, default=None)
        if not manifest or "tasks" not in manifest:
            raise RuntimeError(f"Queue manifest missing or invalid at {m_path}")
        return manifest

    def save_manifest(self, manifest: dict[str, Any]) -> None:
        m_path = get_queue_manifest_bucket_path(self.run_tag)
        self.bucket.write_json(m_path, manifest)

    def inspect_queue_state(self, total_tasks: int) -> tuple[set[str], set[str]]:
        """
        Inspect `control/queue/{run_tag}/` in 1 `list_files_meta` call.
        Returns `(done_task_ids, active_claimed_task_ids)`.
        """
        items = self.bucket.list_files_meta(prefix=self.prefix, recursive=True)
        done_ids: set[str] = set()
        claimed_ids: set[str] = set()
        if not items:
            return done_ids, claimed_ids

        server_anchor = max(
            datetime.now(timezone.utc),
            max(it.uploaded_at for it in items),
        )
        base = f"{self.prefix}/"
        for it in items:
            if not it.path.startswith(base):
                continue
            rel = it.path[len(base):]
            if rel.startswith("done/") and rel.endswith(".json"):
                done_ids.add(rel[len("done/"):-5])
            elif rel.startswith("claims/") and "__node_" in rel:
                if (server_anchor - it.uploaded_at).total_seconds() < self.lease_ttl_seconds:
                    tid = rel[len("claims/"):].split("__node_", 1)[0]
                    claimed_ids.add(tid)

        return done_ids, claimed_ids

    def get_global_progress(self, manifest: dict[str, Any] | None = None) -> tuple[int, int, int, int]:
        """Return `(done_count, active_claimed_count, unclaimed_count, total_tasks)`."""
        m = manifest if manifest is not None else self.load_manifest()
        total = int(m.get("total_tasks", len(m.get("tasks", []))))
        if total == 0:
            return 0, 0, 0, 0
        done_ids, claimed_ids = self.inspect_queue_state(total)
        active_claims = len(claimed_ids - done_ids)
        done_cnt = len(done_ids)
        unclaimed = max(0, total - done_cnt - active_claims)
        return done_cnt, active_claims, unclaimed, total

    def claim_next_task(
        self,
        manifest: dict[str, Any],
        node_id: int,
        is_first_claim: bool = False,
        total_nodes: int = TOTAL_NOTEBOOKS,
    ) -> tuple[dict[str, Any] | None, str | None, bool]:
        """
        Claim the next available chunk task without overlap.
        Returns `(task_dict, owned_claim_path, all_done_globally)`.
        """
        tasks: list[dict[str, Any]] = manifest.get("tasks", [])
        total_tasks = len(tasks)
        if total_tasks == 0:
            return None, None, True

        while True:
            done_ids, claimed_ids = self.inspect_queue_state(total_tasks)
            if len(done_ids) >= total_tasks:
                return None, None, True

            available = [
                t for t in tasks
                if t["task_id"] not in done_ids and t["task_id"] not in claimed_ids
            ]
            if not available:
                # Remaining tasks are actively leased by sibling nodes
                return None, None, False

            cand = available[0]
            if is_first_claim and int(node_id) < total_tasks:
                pref_id = f"{int(node_id):04d}"
                for t in available:
                    if t["task_id"] == pref_id:
                        cand = t
                        break

            lock_prefix = f"{self.prefix}/claims/{cand['task_id']}"
            claim_path = self.bucket.acquire_disjoint_mutex(
                lock_prefix=lock_prefix,
                node_id=int(node_id),
                payload={"task_id": cand["task_id"], "exchange": cand["exchange"], "chunk_idx": cand["chunk_idx"]},
                barrier_seconds=self.barrier_seconds,
                lease_ttl_seconds=self.lease_ttl_seconds,
            )
            if claim_path is not None:
                done_marker = f"{self.prefix}/done/{cand['task_id']}.json"
                if self.bucket.path_exists(done_marker):
                    self.bucket.delete_paths([claim_path])
                    is_first_claim = False
                    continue
                return cand, claim_path, False

            is_first_claim = False

    def verify_fencing_before_commit(self, task_id: str, claim_path: str, node_id: int) -> bool:
        """Verify `node_id` still owns `task_id` and `done/{task_id}.json` has not landed."""
        done_marker = f"{self.prefix}/done/{task_id}.json"
        if self.bucket.path_exists(done_marker):
            try:
                self.bucket.delete_paths([claim_path])
            except Exception:
                pass
            return False

        lock_prefix = f"{self.prefix}/claims/{task_id}"
        still_owner = self.bucket.verify_disjoint_mutex_owner(
            lock_prefix=lock_prefix,
            node_id=int(node_id),
            lease_ttl_seconds=self.lease_ttl_seconds,
        )
        if not still_owner:
            try:
                self.bucket.delete_paths([claim_path])
            except Exception:
                pass
            return False
        return True

    def release_claim(self, claim_path: str | None) -> None:
        """Explicitly release an unfinished claim (on timeout / rate-limit / SIGTERM) for immediate steal."""
        if claim_path:
            try:
                self.bucket.delete_paths([claim_path])
            except Exception as exc:
                print(f"[DynamicTaskQueue] Warning releasing claim {claim_path}: {exc}", flush=True)

    def release_all_node_claims(self, node_id: int) -> None:
        """Sweep and delete any lingering claim files belonging to `node_id`."""
        suffix = f"__node_{int(node_id):02d}.json"
        items = self.bucket.list_files_meta(prefix=f"{self.prefix}/claims", recursive=False)
        mine = [it.path for it in items if it.path.endswith(suffix)]
        if mine:
            try:
                self.bucket.delete_paths(mine)
            except Exception:
                pass
