"""
Hugging Face Storage Bucket (`repo_type="bucket"`) client wrapper for `tdv v2`,
including server-stamped `uploaded_at` metadata listing and disjoint-file
server-timestamp mutual exclusion (`acquire_disjoint_mutex`).
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

import pandas as pd
from huggingface_hub import (
    batch_bucket_files,
    download_bucket_files,
    get_bucket_paths_info,
    list_bucket_tree,
)

from tdv.config import (
    DEFAULT_HF_BUCKET_ID,
    QUEUE_ACQUIRE_BARRIER_SECONDS,
    QUEUE_LEASE_TTL_SECONDS,
    get_chunk_bucket_path,
)
from tdv.crypto import decrypt_dataframe_parquet


@dataclass(frozen=True)
class BucketFileMeta:
    """Server metadata for a single file in a Hugging Face Storage Bucket."""

    path: str
    size: int
    uploaded_at: datetime


class BucketClient:
    """Thread-safe wrapper around Hugging Face Storage Bucket operations."""

    def __init__(
        self,
        bucket_id: str | None = None,
        token: str | None = None,
        max_retries: int = 5,
        base_backoff: float = 2.0,
    ) -> None:
        self.bucket_id = (
            bucket_id
            or os.environ.get("HF_BUCKET_ID", "").strip()
            or os.environ.get("HF_REPO_ID", "").strip()
            or DEFAULT_HF_BUCKET_ID
        )
        self.token = token or os.environ.get("HF_TOKEN", "").strip() or None
        self.max_retries = max_retries
        self.base_backoff = base_backoff

    def _retry(self, op_name: str, fn, *args, **kwargs):
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                return fn(*args, **kwargs)
            except Exception as exc:
                last_exc = exc
                if attempt == self.max_retries:
                    break
                sleep_s = self.base_backoff * (2 ** (attempt - 1))
                print(
                    f"[BucketClient] {op_name} attempt {attempt}/{self.max_retries} "
                    f"failed ({exc}); retrying in {sleep_s:.1f}s...",
                    flush=True,
                )
                time.sleep(sleep_s)
        raise RuntimeError(
            f"[BucketClient] {op_name} failed after {self.max_retries} attempts: {last_exc}"
        ) from last_exc

    def path_exists(self, remote_path: str) -> bool:
        norm_path = remote_path.lstrip("/")

        def _check() -> bool:
            infos = list(
                get_bucket_paths_info(
                    self.bucket_id,
                    paths=[norm_path],
                    token=self.token,
                )
            )
            for item in infos:
                if getattr(item, "path", None) == norm_path:
                    return bool(getattr(item, "exists", True))
            return False

        return bool(self._retry(f"path_exists({norm_path})", _check))

    def list_files_meta(self, prefix: str | None = None, recursive: bool = True) -> list[BucketFileMeta]:
        """
        List all files under `prefix` along with Hugging Face Hub's authoritative
        server-stamped `uploaded_at` timestamp.
        """
        norm_prefix = prefix.strip("/") if prefix else None

        def _list() -> list[BucketFileMeta]:
            items = list_bucket_tree(
                self.bucket_id,
                prefix=norm_prefix,
                recursive=recursive,
                token=self.token,
            )
            fallback_now = datetime.now(timezone.utc)
            out: list[BucketFileMeta] = []
            for item in items:
                p = getattr(item, "path", None)
                item_type = getattr(item, "type", "file")
                if not p or item_type == "directory":
                    continue
                up_dt = getattr(item, "uploaded_at", None) or getattr(item, "mtime", None) or fallback_now
                if up_dt.tzinfo is None:
                    up_dt = up_dt.replace(tzinfo=timezone.utc)
                else:
                    up_dt = up_dt.astimezone(timezone.utc)
                out.append(
                    BucketFileMeta(
                        path=p.lstrip("/"),
                        size=int(getattr(item, "size", 0) or 0),
                        uploaded_at=up_dt,
                    )
                )
            return out

        return self._retry(f"list_files_meta({norm_prefix})", _list)

    def list_paths(self, prefix: str | None = None, recursive: bool = True) -> set[str]:
        return {m.path for m in self.list_files_meta(prefix=prefix, recursive=recursive)}

    def download_bytes(self, remote_path: str, must_exist: bool = False) -> bytes | None:
        norm_path = remote_path.lstrip("/")
        if not must_exist and not self.path_exists(norm_path):
            return None

        def _dl() -> bytes:
            with tempfile.TemporaryDirectory(prefix="tdv2_dl_") as tmp_dir:
                local_target = Path(tmp_dir) / Path(norm_path).name
                download_bucket_files(
                    self.bucket_id,
                    files=[(norm_path, str(local_target))],
                    token=self.token,
                )
                if not local_target.exists():
                    raise FileNotFoundError(
                        f"Bucket download did not materialize {local_target} for {norm_path}"
                    )
                return local_target.read_bytes()

        return self._retry(f"download_bytes({norm_path})", _dl)

    def download_many_bytes(self, remote_paths: Sequence[str]) -> dict[str, bytes]:
        """Download multiple known-existing remote files in a single `download_bucket_files` call."""
        norm_list = [p.lstrip("/") for p in remote_paths if p]
        if not norm_list:
            return {}

        def _dl_many() -> dict[str, bytes]:
            with tempfile.TemporaryDirectory(prefix="tdv2_dlm_") as tmp_dir:
                pairs: list[tuple[str, str]] = []
                for idx, rp in enumerate(norm_list):
                    loc = Path(tmp_dir) / f"{idx:05d}_{Path(rp).name}"
                    pairs.append((rp, str(loc)))
                download_bucket_files(self.bucket_id, files=pairs, token=self.token)
                result: dict[str, bytes] = {}
                for rp, loc_str in pairs:
                    lp = Path(loc_str)
                    if lp.exists():
                        result[rp] = lp.read_bytes()
                return result

        return self._retry(f"download_many_bytes(n={len(norm_list)})", _dl_many)

    def upload_files_batch(
        self,
        add_files: Sequence[tuple[bytes | str | Path, str]],
        delete_paths: Sequence[str] | None = None,
    ) -> None:
        """Atomically upload/overwrite and/or delete multiple files in a single batch transaction."""
        normalized_add = [(src, dst.lstrip("/")) for src, dst in add_files]
        normalized_del = [p.lstrip("/") for p in (delete_paths or []) if p]
        if not normalized_add and not normalized_del:
            return

        def _batch() -> None:
            batch_bucket_files(
                self.bucket_id,
                add=normalized_add if normalized_add else None,
                delete=normalized_del if normalized_del else None,
                token=self.token,
            )

        self._retry(
            f"upload_files_batch(add={len(normalized_add)}, delete={len(normalized_del)})",
            _batch,
        )

    def upload_bytes(self, remote_path: str, content: bytes) -> None:
        self.upload_files_batch([(content, remote_path.lstrip("/"))])

    def delete_paths(self, remote_paths: Sequence[str]) -> None:
        if not remote_paths:
            return
        self.upload_files_batch([], delete_paths=remote_paths)

    def read_json(self, remote_path: str, default: dict[str, Any] | None = None) -> dict[str, Any]:
        raw = self.download_bytes(remote_path, must_exist=False)
        if raw is None:
            return dict(default) if default is not None else {}
        return json.loads(raw.decode("utf-8"))

    def write_json(self, remote_path: str, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
        self.upload_bytes(remote_path, raw)

    def acquire_disjoint_mutex(
        self,
        lock_prefix: str,
        node_id: int,
        payload: dict[str, Any] | None = None,
        barrier_seconds: float = QUEUE_ACQUIRE_BARRIER_SECONDS,
        lease_ttl_seconds: float = QUEUE_LEASE_TTL_SECONDS,
    ) -> str | None:
        """
        Acquire mutual exclusion on `lock_prefix` without native object-store CAS:
          1. Writes strictly to disjoint path `{lock_prefix}__node_{node_id:02d}.json`
             (never overwriting another node's lock file).
          2. Waits `barrier_seconds` (`2.0s >> 1ms` HF Hub `uploaded_at` resolution).
          3. Lists `{lock_prefix}` parent folder, anchors `server_now` purely on HF Hub's
             own `uploaded_at` timestamps (zero local container clock skew!), filters out
             expired leases (`age >= lease_ttl_seconds`), and selects
             `min(contenders, key=lambda c: (c.uploaded_at, c.node_id))`.
          4. Returns the owned lock file path if won; deletes own file and returns `None` if lost.
        """
        norm_base = lock_prefix.lstrip("/")
        my_path = f"{norm_base}__node_{int(node_id):02d}.json"
        body = dict(payload or {})
        body["node_id"] = int(node_id)
        self.upload_bytes(my_path, json.dumps(body, sort_keys=True).encode("utf-8"))

        if barrier_seconds > 0:
            time.sleep(barrier_seconds)

        parent_dir = str(Path(norm_base).parent).replace("\\", "/")
        prefix_filter = f"{norm_base}__node_"
        entries = [
            it for it in self.list_files_meta(prefix=parent_dir, recursive=False)
            if it.path.startswith(prefix_filter) and it.path.endswith(".json")
        ]
        if not entries:
            self.delete_paths([my_path])
            return None

        # Anchor server_now on the freshest server-stamped `uploaded_at` (including our just-written file!)
        server_now = max(it.uploaded_at for it in entries)
        contenders: list[tuple[datetime, int, str]] = []
        stale_paths: list[str] = []
        for it in entries:
            age_sec = (server_now - it.uploaded_at).total_seconds()
            if age_sec >= lease_ttl_seconds:
                stale_paths.append(it.path)
                continue
            tail = it.path[len(prefix_filter):]
            num_str = tail.split(".", 1)[0]
            if num_str.isdigit():
                contenders.append((it.uploaded_at, int(num_str), it.path))

        if stale_paths:
            try:
                self.delete_paths(stale_paths)
            except Exception:
                pass

        if not contenders:
            self.delete_paths([my_path])
            return None

        _, winner_node, _ = min(contenders, key=lambda c: (c[0], c[1]))
        if winner_node == int(node_id):
            return my_path

        self.delete_paths([my_path])
        return None

    def verify_disjoint_mutex_owner(
        self,
        lock_prefix: str,
        node_id: int,
        lease_ttl_seconds: float = QUEUE_LEASE_TTL_SECONDS,
    ) -> bool:
        """
        Pre-commit Lease Fencing Check: verify `node_id` still holds the active winning
        lease for `lock_prefix` right before committing data.
        """
        norm_base = lock_prefix.lstrip("/")
        parent_dir = str(Path(norm_base).parent).replace("\\", "/")
        prefix_filter = f"{norm_base}__node_"
        entries = [
            it for it in self.list_files_meta(prefix=parent_dir, recursive=False)
            if it.path.startswith(prefix_filter) and it.path.endswith(".json")
        ]
        if not entries:
            return False

        now_utc = max(datetime.now(timezone.utc), max(it.uploaded_at for it in entries))
        contenders: list[tuple[datetime, int]] = []
        for it in entries:
            if (now_utc - it.uploaded_at).total_seconds() >= lease_ttl_seconds:
                continue
            tail = it.path[len(prefix_filter):]
            num_str = tail.split(".", 1)[0]
            if num_str.isdigit():
                contenders.append((it.uploaded_at, int(num_str)))

        if not contenders:
            return False
        _, winner_node = min(contenders, key=lambda c: (c[0], c[1]))
        return winner_node == int(node_id)

    def download_encrypted_chunk(
        self,
        exchange: str,
        interval: str,
        chunk_idx: int,
        fernet_key: bytes,
    ) -> tuple[pd.DataFrame | None, bool]:
        remote_path = get_chunk_bucket_path(exchange, interval, chunk_idx)
        raw_enc = self.download_bytes(remote_path, must_exist=False)
        if raw_enc is None:
            return None, False

        try:
            df = decrypt_dataframe_parquet(raw_enc, fernet_key)
            return df, True
        except Exception as exc:
            raise RuntimeError(
                f"Failed to decrypt existing bucket chunk {remote_path}: {exc}"
            ) from exc
