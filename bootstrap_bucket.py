"""
One-Command Hugging Face Bucket Bootstrap Utility (`bootstrap_bucket.py`).

Initializes a brand-new `tdv v2` Hugging Face Storage Bucket (`thonguyen511/tdv_v2`):
1. Uploads `control/only-exchange.csv` from local `only-exchange.csv`.
2. Authenticates/verifies all 21 TradingView account slots (`control/jwt/node_{0..20}.json.enc`)
   encrypting them with `DATA_PASSWORD` (reusing any provided cached cookies first so
   TradingView's `/accounts/signin/` endpoint is never hammered unnecessarily).
3. Initializes a clean `control/state.json` (`phase = "idle"`).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from tdv.bucket import BucketClient
from tdv.config import (
    BUCKET_EXCHANGES_PATH,
    BUCKET_STATE_PATH,
    DEFAULT_HF_BUCKET_ID,
    TOTAL_JWT_SLOTS,
    get_jwt_bucket_path,
    get_repo_root,
)
from tdv.crypto import decrypt_json, derive_key, encrypt_json
from tdv.jwt_manager import (
    JWTManager,
    extract_jwt_from_cookies,
    http_signin_and_extract,
    is_jwt_alive,
)
from fleet_manager import default_fleet_state


def parse_env_file(env_path: Path) -> dict[str, Any]:
    lines = [ln.strip() for ln in env_path.read_text(encoding="utf-8").splitlines() if ln.strip() and not ln.strip().startswith("#")]
    kaggle_tokens = [ln for ln in lines if ln.startswith("KGAT_")]
    gh_pat = next((ln for ln in lines if ln.startswith(("ghp_", "github_pat_"))), "")
    hf_token = next((ln for ln in lines if ln.startswith("hf_")), "")
    tv_accounts: list[tuple[str, str]] = []
    data_pass = ""
    for ln in lines:
        if ln.startswith(("KGAT_", "ghp_", "github_pat_", "hf_")):
            continue
        if ":" in ln and "@" in ln.split(":", 1)[0]:
            em, pw = ln.split(":", 1)
            tv_accounts.append((em.strip(), pw.strip()))
        else:
            data_pass = ln
    return {
        "kaggle_tokens": kaggle_tokens,
        "gh_pat": gh_pat,
        "hf_token": hf_token,
        "data_password": data_pass,
        "tv_accounts": tv_accounts,
    }


def load_cached_cookies_from_source_bucket(
    hf_token: str,
    source_bucket_id: str,
    source_password: str,
) -> dict[str, dict[str, Any]]:
    """Optional reuse of long-lived `sessionid` cookies from a prior bucket keyed by email."""
    out: dict[str, dict[str, Any]] = {}
    if not source_bucket_id or not source_password:
        return out
    src_bkt = BucketClient(bucket_id=source_bucket_id, token=hf_token)
    src_key = derive_key(source_password)
    paths = [f"control/jwt/node_{i}.json.enc" for i in range(20)]
    existing = src_bkt.list_paths(prefix="control/jwt", recursive=False)
    present = [p for p in paths if p in existing]
    blobs = src_bkt.download_many_bytes(present)
    for _, raw in blobs.items():
        try:
            rec = decrypt_json(raw, src_key)
            em = str(rec.get("email", "")).strip().lower()
            if em and rec.get("sessionid"):
                out[em] = rec
        except Exception:
            continue
    return out


def bootstrap_bucket(
    env_path: Path,
    bucket_id: str = DEFAULT_HF_BUCKET_ID,
    source_cookie_bucket: str = "",
    source_cookie_password: str = "",
) -> int:
    cfg = parse_env_file(env_path)
    hf_token = cfg["hf_token"] or os.environ.get("HF_TOKEN", "").strip()
    data_pass = cfg["data_password"] or os.environ.get("DATA_PASSWORD", "").strip()
    tv_accounts: list[tuple[str, str]] = cfg["tv_accounts"]

    if not hf_token or not data_pass:
        print("[Bootstrap] ERROR: Missing HF_TOKEN or DATA_PASSWORD.", file=sys.stderr)
        return 1
    if len(tv_accounts) < 1:
        print("[Bootstrap] ERROR: No TradingView email:password entries found.", file=sys.stderr)
        return 1

    target_bkt = BucketClient(bucket_id=bucket_id, token=hf_token)
    new_key = derive_key(data_pass)

    # Check already-bootstrapped records in target bucket first so reruns are idempotent!
    existing_target_jwts = target_bkt.list_paths(prefix="control/jwt", recursive=False)
    target_blobs = target_bkt.download_many_bytes(sorted(existing_target_jwts)) if existing_target_jwts else {}
    cached_by_email: dict[str, dict[str, Any]] = {}
    for _, raw in target_blobs.items():
        try:
            rec = decrypt_json(raw, new_key)
            em = str(rec.get("email", "")).strip().lower()
            if em and rec.get("sessionid"):
                cached_by_email[em] = rec
        except Exception:
            continue

    if source_cookie_bucket and source_cookie_password:
        src_cookies = load_cached_cookies_from_source_bucket(hf_token, source_cookie_bucket, source_cookie_password)
        for em, rec in src_cookies.items():
            cached_by_email.setdefault(em, rec)

    # 1. Upload `control/only-exchange.csv`
    ex_csv = get_repo_root() / "only-exchange.csv"
    adds: list[tuple[bytes, str]] = []
    if ex_csv.exists():
        adds.append((ex_csv.read_bytes(), BUCKET_EXCHANGES_PATH))

    # 2. Build & verify all `TOTAL_JWT_SLOTS` (`0..20`) encrypted JWT records
    slots_to_fill = min(TOTAL_JWT_SLOTS, len(tv_accounts))
    verified_slots = 0
    for slot_idx in range(slots_to_fill):
        email, password = tv_accounts[slot_idx]
        em_lower = email.lower()
        prior = cached_by_email.get(em_lower, {})
        sid = str(prior.get("sessionid", ""))
        sid_sign = str(prior.get("sessionid_sign", ""))
        jwt_tok = str(prior.get("jwt_token", ""))

        alive, payload = is_jwt_alive(jwt_tok, safety_margin_seconds=3600)
        if not alive and sid:
            fresh_tok = extract_jwt_from_cookies(sid, sid_sign)
            alive, payload = is_jwt_alive(fresh_tok, safety_margin_seconds=60)
            if alive and fresh_tok:
                jwt_tok = fresh_tok

        if not alive:
            time.sleep(1.5)
            res = http_signin_and_extract(email, password)
            if res:
                sid = res["sessionid"]
                sid_sign = res["sessionid_sign"]
                jwt_tok = res["jwt_token"]
                alive, payload = is_jwt_alive(jwt_tok, safety_margin_seconds=60)

        if not alive:
            print(f"[Bootstrap] WARNING: Slot {slot_idx:02d} ({email}) could not obtain live JWT yet; storing credentials for runtime fallback.")
            payload = {"user_id": 0, "exp": 0, "iat": 0, "plan": ""}
        else:
            verified_slots += 1
            print(f"[Bootstrap] Slot {slot_idx:02d} ({email}): VERIFIED (user_id={payload.get('user_id')})")

        rec = JWTManager._build_record(
            slot_idx=slot_idx,
            jwt_token=jwt_tok if alive else "",
            payload=payload,
            email=email,
            password=password,
            sessionid=sid,
            sessionid_sign=sid_sign,
        )
        adds.append((encrypt_json(rec, new_key), get_jwt_bucket_path(slot_idx)))

    # 3. Initialize clean `control/state.json` if absent
    if not target_bkt.path_exists(BUCKET_STATE_PATH):
        init_state = default_fleet_state(phase="idle", run_tag="INITIAL", target_phase="initial")
        adds.append((json.dumps(init_state, indent=2, sort_keys=True).encode("utf-8"), BUCKET_STATE_PATH))

    target_bkt.upload_files_batch(adds)
    print(
        f"\n[Bootstrap] SUCCESS: Uploaded {len(adds)} control/JWT files to {bucket_id} "
        f"({verified_slots}/{slots_to_fill} JWT slots live-verified)!"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Bootstrap TDV v2 Hugging Face Storage Bucket")
    parser.add_argument("--env-file", type=str, required=True, help="Path to workspace .env file")
    parser.add_argument("--bucket-id", type=str, default=DEFAULT_HF_BUCKET_ID)
    parser.add_argument("--reuse-cookie-bucket", type=str, default="")
    parser.add_argument("--reuse-cookie-password", type=str, default="")
    args = parser.parse_args()

    return bootstrap_bucket(
        env_path=Path(args.env_file),
        bucket_id=args.bucket_id,
        source_cookie_bucket=args.reuse_cookie_bucket,
        source_cookie_password=args.reuse_cookie_password,
    )


if __name__ == "__main__":
    raise SystemExit(main())
