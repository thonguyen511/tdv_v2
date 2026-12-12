"""
Event-Driven Fleet Orchestrator for `tdv v2` (`fleet_manager.py`).

Orchestrates:
  - `START_INITIAL` / `TRIGGER_WEEKLY` -> `Phase 0: tdv-discovery`
  - `DISCOVERY_DONE` -> Dynamic Work-Stealing Worker Pool (`tdv-node-0..19`, zero `map.json`)
  - Global Queue `100%` Done -> Final `log/{EXCHANGE}_{yyyy}.csv` compaction + catalog fold-back
    -> First hop of the Zero-Cron Peer-to-Peer Kaggle Standby Relay Chain (`tdv-standby`)
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

from tdv.bucket import BucketClient
from tdv.catalog import (
    fold_completed_run_statuses_into_catalog,
    load_catalog_from_bucket,
    save_catalog_and_index_to_bucket,
)
from tdv.config import (
    BUCKET_NODES_RECEIPT_DIR,
    BUCKET_STATE_PATH,
    DEFAULT_GITHUB_REPO,
    DEFAULT_HF_BUCKET_ID,
    DISCOVERY_KERNEL_SLUG,
    DISCOVERY_KERNEL_TITLE,
    DISCOVERY_NOTEBOOK_ID,
    ERROR_COOLDOWN_SECONDS,
    MAX_CONSECUTIVE_NODE_FAILURES,
    NODES_PER_KAGGLE_ACCOUNT,
    RATE_LIMIT_COOLDOWN_SECONDS,
    STANDBY_CALLBACK_NODE_ID,
    STANDBY_KERNEL_SLUG,
    STANDBY_KERNEL_TITLE,
    TOTAL_KAGGLE_ACCOUNTS,
    TOTAL_NOTEBOOKS,
    compute_next_monday_utc,
    compute_weekly_run_tag,
    get_worker_kernel_slug,
    get_worker_kernel_title,
    resolve_year_from_run_tag,
)
from tdv.crypto import derive_key
from tdv.exchange_log import (
    collect_run_statuses_from_exchange_logs,
    flush_all_pending_log_deltas,
)
from tdv.kaggle_api import (
    build_standby_runner_script,
    delete_kernel_if_exists,
    get_account_index_for_node,
    get_kernel_state,
    load_kaggle_tokens,
    push_kaggle_kernel,
    resolve_all_usernames,
    verify_kernel_boot,
    wait_until_kernel_not_running,
)
from tdv.task_queue import DynamicTaskQueue


def default_fleet_state(
    phase: str = "idle",
    run_tag: str = "INITIAL",
    target_phase: str = "initial",
) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).isoformat()
    return {
        "phase": phase,
        "target_phase": target_phase,
        "run_tag": run_tag,
        "updated_at": now_iso,
        "discovery": {"status": "IDLE", "account_idx": 0, "retries": 0, "updated_at": now_iso},
        "nodes": {
            str(i): {"status": "IDLE", "retries": 0, "updated_at": now_iso}
            for i in range(TOTAL_NOTEBOOKS)
        },
        "standby": {"status": "IDLE", "generation": 0, "updated_at": now_iso},
    }


def save_fleet_state(bucket: BucketClient, state: dict[str, Any]) -> None:
    state["updated_at"] = datetime.now(timezone.utc).isoformat()
    bucket.write_json(BUCKET_STATE_PATH, state)


def load_fleet_state(bucket: BucketClient) -> dict[str, Any]:
    state = bucket.read_json(BUCKET_STATE_PATH, default=None)
    if not state or "nodes" not in state:
        return default_fleet_state()
    now_iso = datetime.now(timezone.utc).isoformat()
    nodes = state.setdefault("nodes", {})
    for i in range(TOTAL_NOTEBOOKS):
        nodes.setdefault(str(i), {"status": "IDLE", "retries": 0, "updated_at": now_iso})
    state.setdefault("discovery", {"status": "IDLE", "account_idx": 0, "retries": 0, "updated_at": now_iso})
    state.setdefault("standby", {"status": "IDLE", "generation": 0, "updated_at": now_iso})
    return state


def sync_atomic_node_receipts(bucket: BucketClient, state: dict[str, Any]) -> None:
    """Fold atomic `control/nodes/node_{0..19}.json` receipts into `state` (immune to GH concurrency)."""
    run_tag = str(state.get("run_tag", ""))
    metas = bucket.list_files_meta(prefix=BUCKET_NODES_RECEIPT_DIR, recursive=False)
    paths = [m.path for m in metas if m.path.endswith(".json")]
    if not paths:
        return
    blobs = bucket.download_many_bytes(paths)
    for p, raw in blobs.items():
        try:
            rec = json.loads(raw.decode("utf-8"))
        except Exception:
            continue
        if str(rec.get("run_tag", "")) != run_tag:
            continue
        nid = rec.get("node_id")
        st = str(rec.get("status", "")).upper()
        if p.endswith("discovery.json") or nid == DISCOVERY_NOTEBOOK_ID:
            if st in ("DISCOVERY_DONE", "DISCOVERY_ERROR", "AUTH_FAILED", "TIMEOUT"):
                state["discovery"]["last_receipt"] = st
        elif isinstance(nid, int) and 0 <= nid < TOTAL_NOTEBOOKS:
            n_entry = state["nodes"].setdefault(str(nid), {"status": "IDLE", "retries": 0})
            if n_entry.get("status") == "RUNNING" and st in ("DONE", "TIMEOUT", "RATE_LIMITED", "AUTH_FAILED", "ERROR"):
                n_entry["last_receipt"] = st


def clear_node_receipts(bucket: BucketClient) -> None:
    metas = bucket.list_files_meta(prefix=BUCKET_NODES_RECEIPT_DIR, recursive=False)
    paths = [m.path for m in metas if m.path.endswith(".json")]
    if paths:
        bucket.delete_paths(paths)


def delete_all_worker_kernels(tokens: list[str], usernames: dict[int, str], wait_if_running: bool = False) -> None:
    for node_id in range(TOTAL_NOTEBOOKS):
        acc_idx = get_account_index_for_node(node_id)
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        if tok and uname:
            delete_kernel_if_exists(uname, get_worker_kernel_slug(node_id), tok, wait_if_running=wait_if_running)


def delete_all_discovery_kernels(tokens: list[str], usernames: dict[int, str]) -> None:
    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        if tok and uname:
            delete_kernel_if_exists(uname, DISCOVERY_KERNEL_SLUG, tok, wait_if_running=False)


def delete_all_standby_kernels(
    tokens: list[str],
    usernames: dict[int, str],
    exclude_account_idx: int | None = None,
) -> None:
    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        if exclude_account_idx is not None and acc_idx == exclude_account_idx:
            continue
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        if tok and uname:
            delete_kernel_if_exists(uname, STANDBY_KERNEL_SLUG, tok, wait_if_running=False)


def build_discovery_runner_script(run_tag: str, exchanges_filter: str = "", max_syms: str = "") -> str:
    hf_token = os.environ.get("HF_TOKEN", "").strip()
    hf_bucket = os.environ.get("HF_BUCKET_ID", DEFAULT_HF_BUCKET_ID).strip()
    data_password = os.environ.get("DATA_PASSWORD", "").strip()
    gh_pat = os.environ.get("GH_PAT", "").strip()
    gh_repo = os.environ.get("GITHUB_REPO", DEFAULT_GITHUB_REPO).strip()
    tv_login_pass = os.environ.get("TV_LOGIN_PASSWORD", "").strip()
    tv_sessions_json = os.environ.get("TV_SESSIONS_JSON", "").strip()
    tv_emails_json = os.environ.get("TV_EMAILS_JSON", "").strip()

    return f'''import os
import shutil
import subprocess
import sys

os.environ["HF_HOME"] = "/tmp/hf_cache"
os.environ["TDV_STAGING_DIR"] = "/tmp/tdv_v2_staging"
os.environ["NOTEBOOK_ID"] = "{DISCOVERY_NOTEBOOK_ID}"
os.environ["HF_TOKEN"] = {json.dumps(hf_token)}
os.environ["HF_BUCKET_ID"] = {json.dumps(hf_bucket)}
os.environ["DATA_PASSWORD"] = {json.dumps(data_password)}
os.environ["GH_PAT"] = {json.dumps(gh_pat)}
os.environ["GITHUB_REPO"] = {json.dumps(gh_repo)}
os.environ["PIPELINE_PHASE"] = "discovery"
os.environ["WEEK_TAG"] = {json.dumps(run_tag)}
os.environ["TV_LOGIN_PASSWORD"] = {json.dumps(tv_login_pass)}
os.environ["TV_SESSIONS_JSON"] = {json.dumps(tv_sessions_json)}
os.environ["TV_EMAILS_JSON"] = {json.dumps(tv_emails_json)}
os.environ["TDV_EXCHANGES_FILTER"] = {json.dumps(exchanges_filter)}
os.environ["TDV_MAX_SYMBOLS_PER_EXCHANGE"] = {json.dumps(max_syms)}

print("=== [TDV v2 Discovery Runner] Bootstrapping Phase 0 ({run_tag}) ===", flush=True)

subprocess.run(
    [
        sys.executable, "-m", "pip", "install", "-q", "--upgrade",
        "huggingface_hub>=1.5.0", "hf-xet>=1.5.2",
        "cryptography", "websocket-client", "aiohttp", "pandas", "pyarrow", "requests",
    ],
    check=True,
)

repo_dir = "/tmp/tdv_v2_repo"
if os.path.exists(repo_dir):
    shutil.rmtree(repo_dir, ignore_errors=True)

clone_url = f"https://{{os.environ['GH_PAT']}}@github.com/{gh_repo}.git" if os.environ.get("GH_PAT") else "https://github.com/{gh_repo}.git"
subprocess.run(["git", "clone", "--depth", "1", clone_url, repo_dir], check=True)

proc = subprocess.run(
    [sys.executable, "-u", "-m", "tdv.supervisor", "--notebook-id", "{DISCOVERY_NOTEBOOK_ID}", "--phase", "discovery"],
    cwd=repo_dir,
)
shutil.rmtree(repo_dir, ignore_errors=True)
shutil.rmtree("/tmp/hf_cache", ignore_errors=True)
sys.exit(proc.returncode)
'''


def build_worker_runner_script(node_id: int, phase: str, run_tag: str, start_delay_seconds: int = 0) -> str:
    hf_token = os.environ.get("HF_TOKEN", "").strip()
    hf_bucket = os.environ.get("HF_BUCKET_ID", DEFAULT_HF_BUCKET_ID).strip()
    data_password = os.environ.get("DATA_PASSWORD", "").strip()
    gh_pat = os.environ.get("GH_PAT", "").strip()
    gh_repo = os.environ.get("GITHUB_REPO", DEFAULT_GITHUB_REPO).strip()
    tv_login_pass = os.environ.get("TV_LOGIN_PASSWORD", "").strip()
    tv_sessions_json = os.environ.get("TV_SESSIONS_JSON", "").strip()
    tv_emails_json = os.environ.get("TV_EMAILS_JSON", "").strip()
    ult_session = os.environ.get("TV_ULTIMATE_SESSIONID", "").strip()
    ult_sign = os.environ.get("TV_ULTIMATE_SESSIONID_SIGN", "").strip()

    phase_mode = "initial" if phase == "initial" else "weekly"
    if phase_mode != "initial":
        ult_session = ""
        ult_sign = ""
        ult_ws_url = ""
    else:
        ult_ws_url = os.environ.get("TV_PREMIUM_WS_URL", "").strip() or os.environ.get("TV_ULTIMATE_WS_URL", "").strip()

    return f'''import os
import shutil
import subprocess
import sys

os.environ["HF_HOME"] = "/tmp/hf_cache"
os.environ["TDV_STAGING_DIR"] = "/tmp/tdv_v2_staging"
os.environ["NOTEBOOK_ID"] = "{int(node_id)}"
os.environ["HF_TOKEN"] = {json.dumps(hf_token)}
os.environ["HF_BUCKET_ID"] = {json.dumps(hf_bucket)}
os.environ["DATA_PASSWORD"] = {json.dumps(data_password)}
os.environ["GH_PAT"] = {json.dumps(gh_pat)}
os.environ["GITHUB_REPO"] = {json.dumps(gh_repo)}
os.environ["PIPELINE_PHASE"] = {json.dumps(phase_mode)}
os.environ["WEEK_TAG"] = {json.dumps(run_tag)}
os.environ["START_DELAY_SECONDS"] = "{int(start_delay_seconds)}"
os.environ["TV_LOGIN_PASSWORD"] = {json.dumps(tv_login_pass)}
os.environ["TV_SESSIONS_JSON"] = {json.dumps(tv_sessions_json)}
os.environ["TV_EMAILS_JSON"] = {json.dumps(tv_emails_json)}
os.environ["TV_ULTIMATE_SESSIONID"] = {json.dumps(ult_session)}
os.environ["TV_ULTIMATE_SESSIONID_SIGN"] = {json.dumps(ult_sign)}
os.environ["TV_PREMIUM_WS_URL"] = {json.dumps(ult_ws_url)}

print("=== [TDV v2 Dynamic Worker] Bootstrapping Node {int(node_id)} ({phase_mode} / {run_tag}) ===", flush=True)

subprocess.run(
    [
        sys.executable, "-m", "pip", "install", "-q", "--upgrade",
        "huggingface_hub>=1.5.0", "hf-xet>=1.5.2",
        "cryptography", "websocket-client", "pandas", "pyarrow", "requests",
    ],
    check=True,
)

repo_dir = "/tmp/tdv_v2_repo"
if os.path.exists(repo_dir):
    shutil.rmtree(repo_dir, ignore_errors=True)

clone_url = f"https://{{os.environ['GH_PAT']}}@github.com/{gh_repo}.git" if os.environ.get("GH_PAT") else "https://github.com/{gh_repo}.git"
subprocess.run(["git", "clone", "--depth", "1", clone_url, repo_dir], check=True)

proc = subprocess.run(
    [
        sys.executable, "-u", "-m", "tdv.supervisor",
        "--notebook-id", "{int(node_id)}",
        "--phase", {json.dumps(phase_mode)},
        "--start-delay", "{int(start_delay_seconds)}",
    ],
    cwd=repo_dir,
)
shutil.rmtree(repo_dir, ignore_errors=True)
shutil.rmtree("/tmp/hf_cache", ignore_errors=True)
sys.exit(proc.returncode)
'''


def push_discovery_node(
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
    exchanges_filter: str = "",
    max_syms: str = "",
) -> bool:
    """Launch `tdv-v2-discovery` rotating across accounts `0 -> 1 -> 2 -> 3` with `'queued'`-safe boot check."""
    run_tag = str(state.get("run_tag", "INITIAL"))
    slug = DISCOVERY_KERNEL_SLUG
    title = DISCOVERY_KERNEL_TITLE
    script = build_discovery_runner_script(run_tag=run_tag, exchanges_filter=exchanges_filter, max_syms=max_syms)

    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        if not tok or not uname:
            continue
        delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)
        if not push_kaggle_kernel(uname, slug, title, script, tok):
            continue

        now_iso = datetime.now(timezone.utc).isoformat()
        state["discovery"] = {
            "status": "RUNNING",
            "account_idx": acc_idx,
            "username": uname,
            "launched_at": now_iso,
            "updated_at": now_iso,
        }
        save_fleet_state(bucket, state)

        boot_ok, boot_st = verify_kernel_boot(uname, slug, tok, treat_complete_as_failure=False)
        if boot_ok:
            print(f"[FleetManager] Phase 0 Discovery active on Account {acc_idx} ({uname}/{slug}, '{boot_st}').", flush=True)
            return True
        delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)

    state["discovery"]["status"] = "ERROR"
    save_fleet_state(bucket, state)
    return False


def push_worker_node(
    node_id: int,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
    start_delay_seconds: int = 0,
    wait_if_running: bool = False,
    force_push: bool = False,
    verify_boot: bool = False,
) -> bool:
    acc_idx = get_account_index_for_node(node_id)
    tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
    uname = usernames.get(acc_idx, "")
    if not tok or not uname:
        return False

    slug = get_worker_kernel_slug(node_id)
    title = get_worker_kernel_title(node_id)
    k_state = (
        wait_until_kernel_not_running(uname, slug, tok, max_wait_seconds=90)
        if wait_if_running
        else get_kernel_state(uname, slug, tok)
    )
    if not force_push and k_state in ("running", "queued"):
        state["nodes"][str(node_id)]["status"] = "RUNNING"
        return True

    if k_state != "not_found":
        delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)

    phase = str(state.get("phase", "initial"))
    run_tag = str(state.get("run_tag", "INITIAL" if phase == "initial" else phase))
    script = build_worker_runner_script(node_id=node_id, phase=phase, run_tag=run_tag, start_delay_seconds=start_delay_seconds)

    if not push_kaggle_kernel(uname, slug, title, script, tok):
        return False

    if verify_boot:
        boot_ok, _ = verify_kernel_boot(uname, slug, tok, treat_complete_as_failure=False)
        if not boot_ok:
            delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)
            return False

    now_iso = datetime.now(timezone.utc).isoformat()
    state["nodes"][str(node_id)]["status"] = "RUNNING"
    state["nodes"][str(node_id)]["launched_at"] = now_iso
    state["nodes"][str(node_id)]["updated_at"] = now_iso
    return True


def launch_first_standby_in_relay_chain(
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
) -> bool:
    """
    Launch `generation = 1` of the Peer-to-Peer Kaggle Standby Relay Chain.
    Persists `session_id` to `control/state.json` BEFORE `verify_kernel_boot` so
    zero unregistered standby sessions can ever exist!
    """
    delete_all_worker_kernels(tokens, usernames, wait_if_running=False)
    delete_all_discovery_kernels(tokens, usernames)

    now_dt = datetime.now(timezone.utc)
    next_weekly_iso = compute_next_monday_utc(now_dt).isoformat()
    slug = STANDBY_KERNEL_SLUG
    title = STANDBY_KERNEL_TITLE

    account_order = [(1 + i) % TOTAL_KAGGLE_ACCOUNTS for i in range(TOTAL_KAGGLE_ACCOUNTS)]
    for acc_idx in account_order:
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        if not tok or not uname:
            continue

        delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)
        gen = 1
        sid = f"sb_{acc_idx}_{int(time.time())}_g{gen}"
        script = build_standby_runner_script(account_idx=acc_idx, session_id=sid, generation=gen, tokens=tokens)

        # Persist state BEFORE/AT push!
        state["phase"] = "standby"
        state["standby"] = {
            "status": "STARTING",
            "account_idx": acc_idx,
            "username": uname,
            "session_id": sid,
            "generation": gen,
            "next_weekly_utc": next_weekly_iso,
            "launched_at": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        save_fleet_state(bucket, state)

        if not push_kaggle_kernel(uname, slug, title, script, tok):
            continue

        boot_ok, boot_st = verify_kernel_boot(uname, slug, tok, treat_complete_as_failure=True)
        if not boot_ok:
            delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)
            continue

        state["standby"]["status"] = "RUNNING"
        state["standby"]["boot_state"] = boot_st
        save_fleet_state(bucket, state)
        delete_all_standby_kernels(tokens, usernames, exclude_account_idx=acc_idx)
        print(
            f"[FleetManager] Standby Relay Chain ACTIVE on Account {acc_idx} "
            f"({uname}/{slug}, state='{boot_st}', next_weekly={next_weekly_iso})!",
            flush=True,
        )
        return True

    state["standby"]["status"] = "ERROR"
    save_fleet_state(bucket, state)
    return False


def finalize_completed_run_and_enter_standby(
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
) -> bool:
    """
    1. Flush any remaining `control/log_deltas/{run_tag}/*` shards into `log/{EXCHANGE}_{year}.csv`.
    2. Fold completed scrape statuses back into `universe/catalog.parquet.enc` + `control/symbol_index.csv`.
    3. Clean worker kernels and launch `generation = 1` of the Kaggle Standby Relay Chain.
    """
    run_tag = str(state.get("run_tag", "INITIAL"))
    year = resolve_year_from_run_tag(run_tag)
    print(f"[FleetManager] Global queue for {run_tag} is 100% DONE! Running final log compaction & catalog fold-back...", flush=True)

    flush_all_pending_log_deltas(bucket=bucket, run_tag=run_tag, year=year, node_id=STANDBY_CALLBACK_NODE_ID)

    data_password = os.environ.get("DATA_PASSWORD", "").strip()
    if data_password:
        try:
            fernet_key = derive_key(data_password)
            cat_df = load_catalog_from_bucket(bucket, fernet_key)
            if not cat_df.empty:
                exchanges = sorted(cat_df["exchange"].unique().tolist())
                run_statuses = collect_run_statuses_from_exchange_logs(bucket, exchanges, run_tag, year)
                updated_cat = fold_completed_run_statuses_into_catalog(cat_df, run_statuses, run_tag)
                save_catalog_and_index_to_bucket(bucket, updated_cat, fernet_key)
                print(f"[FleetManager] Folded {len(run_statuses):,} symbol statuses into catalog.parquet.enc!", flush=True)
        except Exception as exc:
            print(f"[FleetManager] Warning folding statuses into catalog: {exc}", flush=True)

    for i in range(TOTAL_NOTEBOOKS):
        state["nodes"][str(i)]["status"] = "DONE"
    save_fleet_state(bucket, state)
    return launch_first_standby_in_relay_chain(bucket, state, tokens, usernames)


def reconcile_fleet(
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
    force_push: bool = False,
) -> bool:
    sync_atomic_node_receipts(bucket, state)
    phase = str(state.get("phase", "idle"))
    run_tag = str(state.get("run_tag", "INITIAL"))

    if phase == "idle":
        print("[FleetManager] Fleet is IDLE (waiting for 'start_initial' workflow_dispatch).", flush=True)
        return True

    if phase == "standby":
        sb = state.get("standby", {})
        acc = int(sb.get("account_idx", 0) or 0)
        tok = tokens[acc] if acc < len(tokens) else ""
        uname = usernames.get(acc, "")
        if tok and uname and get_kernel_state(uname, STANDBY_KERNEL_SLUG, tok) in ("running", "queued"):
            print(f"[FleetManager] Standby active on Account {acc} ({uname}/{STANDBY_KERNEL_SLUG}).", flush=True)
            return True
        # Check pending relay target too
        p_acc = sb.get("pending_account_idx")
        if p_acc is not None:
            pi = int(p_acc)
            ptok = tokens[pi] if pi < len(tokens) else ""
            puname = usernames.get(pi, "")
            if ptok and puname and get_kernel_state(puname, STANDBY_KERNEL_SLUG, ptok) in ("running", "queued"):
                print(f"[FleetManager] Standby relay active on pending Account {pi} ({puname}/{STANDBY_KERNEL_SLUG}).", flush=True)
                return True
        return launch_first_standby_in_relay_chain(bucket, state, tokens, usernames)

    if phase == "discovery":
        disc = state.get("discovery", {})
        if disc.get("last_receipt") == "DISCOVERY_DONE":
            return handle_node_callback(
                node_id=DISCOVERY_NOTEBOOK_ID,
                callback_status="DISCOVERY_DONE",
                bucket=bucket,
                state=state,
                tokens=tokens,
                usernames=usernames,
            )
        acc = int(disc.get("account_idx", 0) or 0)
        tok = tokens[acc] if acc < len(tokens) else ""
        uname = usernames.get(acc, "")
        if not force_push and tok and uname and get_kernel_state(uname, DISCOVERY_KERNEL_SLUG, tok) in ("running", "queued"):
            print(f"[FleetManager] Phase 0 Discovery currently running on {uname}/{DISCOVERY_KERNEL_SLUG}.", flush=True)
            return True
        return push_discovery_node(bucket, state, tokens, usernames)

    # Worker Phase (`initial` or `WEEK_<WWYY>`)
    queue_coord = DynamicTaskQueue(bucket=bucket, run_tag=run_tag)
    done_cnt, claimed_cnt, unclaimed_cnt, total_tasks = queue_coord.get_global_progress()
    print(
        f"[FleetManager] Queue Progress ({run_tag}): done={done_cnt}/{total_tasks}, "
        f"in_flight={claimed_cnt}, unclaimed={unclaimed_cnt}",
        flush=True,
    )

    if total_tasks == 0 or done_cnt >= total_tasks:
        return finalize_completed_run_and_enter_standby(bucket, state, tokens, usernames)

    if unclaimed_cnt <= 0 and not force_push:
        print("[FleetManager] 0 unclaimed chunks remain (in-flight tail finishing on active workers).", flush=True)
        return True

    needed_workers = unclaimed_cnt
    launched = 0
    for i in range(TOTAL_NOTEBOOKS):
        if launched >= needed_workers and not force_push:
            break
        n_info = state["nodes"][str(i)]
        st = str(n_info.get("status", "IDLE"))
        if st == "AUTH_FAILED":
            continue
        if int(n_info.get("retries", 0)) > MAX_CONSECUTIVE_NODE_FAILURES and not force_push:
            continue

        acc_idx = get_account_index_for_node(i)
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        uname = usernames.get(acc_idx, "")
        live_k = get_kernel_state(uname, get_worker_kernel_slug(i), tok)
        if not force_push and live_k in ("running", "queued"):
            n_info["status"] = "RUNNING"
            continue

        if push_worker_node(i, state, tokens, usernames, force_push=force_push, verify_boot=False):
            launched += 1
            time.sleep(1.5)

    save_fleet_state(bucket, state)
    return True


def start_discovery_cycle(
    bucket: BucketClient,
    tokens: list[str],
    usernames: dict[int, str],
    target_phase: str,
    run_tag: str,
    exchanges_filter: str = "",
    max_syms: str = "",
) -> bool:
    delete_all_standby_kernels(tokens, usernames)
    delete_all_worker_kernels(tokens, usernames, wait_if_running=False)
    delete_all_discovery_kernels(tokens, usernames)
    clear_node_receipts(bucket)

    state = default_fleet_state(phase="discovery", run_tag=run_tag, target_phase=target_phase)
    if exchanges_filter:
        state["exchanges_filter"] = exchanges_filter
    if max_syms:
        state["max_syms"] = max_syms
    save_fleet_state(bucket, state)
    return push_discovery_node(
        bucket=bucket,
        state=state,
        tokens=tokens,
        usernames=usernames,
        exchanges_filter=exchanges_filter,
        max_syms=max_syms,
    )


def handle_node_callback(
    node_id: int,
    callback_status: str,
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
    force_weekly: bool = False,
) -> bool:
    cb = callback_status.strip().upper()
    now_utc = datetime.now(timezone.utc)
    print(f"[FleetManager] Callback: node_id={node_id}, status={cb}, phase={state.get('phase')}", flush=True)

    if cb == "TRIGGER_WEEKLY":
        week_tag = compute_weekly_run_tag(now_utc)
        if not force_weekly:
            if state.get("run_tag") == week_tag and state.get("phase") in ("discovery", week_tag):
                print(f"[FleetManager] {week_tag} already in progress -> reconciling.", flush=True)
                return reconcile_fleet(bucket, state, tokens, usernames)
            if state.get("phase") == "standby" and state.get("run_tag") == week_tag:
                print(f"[FleetManager] {week_tag} already completed -> keeping standby active.", flush=True)
                return reconcile_fleet(bucket, state, tokens, usernames)
        return start_discovery_cycle(
            bucket=bucket,
            tokens=tokens,
            usernames=usernames,
            target_phase=week_tag,
            run_tag=week_tag,
        )

    if int(node_id) == DISCOVERY_NOTEBOOK_ID or cb.startswith("DISCOVERY_"):
        if cb == "DISCOVERY_DONE":
            delete_all_discovery_kernels(tokens, usernames)
            clear_node_receipts(bucket)
            target_phase = str(state.get("target_phase", "initial"))
            run_tag = str(state.get("run_tag", "INITIAL"))
            state["discovery"]["status"] = "DONE"
            state["phase"] = target_phase
            for i in range(TOTAL_NOTEBOOKS):
                state["nodes"][str(i)] = {"status": "IDLE", "retries": 0, "updated_at": now_utc.isoformat()}
            save_fleet_state(bucket, state)
            return reconcile_fleet(bucket, state, tokens, usernames, force_push=True)

        if cb == "AUTH_FAILED":
            state["discovery"]["status"] = "AUTH_FAILED"
            save_fleet_state(bucket, state)
            return True

        retries = int(state["discovery"].get("retries", 0)) + 1
        state["discovery"]["retries"] = retries
        state["discovery"]["status"] = "ERROR"
        save_fleet_state(bucket, state)
        if retries <= 3:
            return push_discovery_node(
                bucket,
                state,
                tokens,
                usernames,
                exchanges_filter=str(state.get("exchanges_filter", "")),
                max_syms=str(state.get("max_syms", "")),
            )
        return False

    # Worker Node Callback (0..19)
    if state.get("phase") in ("standby", "idle", "discovery"):
        print(f"[FleetManager] Ignoring late worker callback ({cb}) during phase='{state.get('phase')}'.", flush=True)
        return True

    n_rec = state["nodes"].setdefault(str(node_id), {"status": "IDLE", "retries": 0})
    n_rec["updated_at"] = now_utc.isoformat()

    if cb == "AUTH_FAILED":
        n_rec["status"] = "AUTH_FAILED"
        save_fleet_state(bucket, state)
        return reconcile_fleet(bucket, state, tokens, usernames)

    run_tag = str(state.get("run_tag", "INITIAL"))
    queue_coord = DynamicTaskQueue(bucket=bucket, run_tag=run_tag)
    done_cnt, _, unclaimed_cnt, total_tasks = queue_coord.get_global_progress()

    if total_tasks == 0 or done_cnt >= total_tasks:
        return finalize_completed_run_and_enter_standby(bucket, state, tokens, usernames)

    if cb == "DONE":
        n_rec["status"] = "IDLE"
        n_rec["retries"] = 0
        save_fleet_state(bucket, state)
        return reconcile_fleet(bucket, state, tokens, usernames)

    if cb == "TIMEOUT":
        n_rec["status"] = "TIMEOUT"
        n_rec["retries"] = 0
        save_fleet_state(bucket, state)
        if unclaimed_cnt > 0:
            push_worker_node(node_id, state, tokens, usernames, wait_if_running=True, verify_boot=True)
            save_fleet_state(bucket, state)
        return reconcile_fleet(bucket, state, tokens, usernames)

    if cb == "RATE_LIMITED":
        retries = int(n_rec.get("retries", 0)) + 1
        n_rec["status"] = "RATE_LIMITED"
        n_rec["retries"] = retries
        save_fleet_state(bucket, state)
        if unclaimed_cnt > 0 and retries <= MAX_CONSECUTIVE_NODE_FAILURES:
            push_worker_node(
                node_id,
                state,
                tokens,
                usernames,
                start_delay_seconds=RATE_LIMIT_COOLDOWN_SECONDS,
                wait_if_running=True,
                verify_boot=True,
            )
            save_fleet_state(bucket, state)
        return reconcile_fleet(bucket, state, tokens, usernames)

    # ERROR
    retries = int(n_rec.get("retries", 0)) + 1
    n_rec["status"] = "ERROR"
    n_rec["retries"] = retries
    save_fleet_state(bucket, state)
    if unclaimed_cnt > 0 and retries <= MAX_CONSECUTIVE_NODE_FAILURES:
        push_worker_node(
            node_id,
            state,
            tokens,
            usernames,
            start_delay_seconds=ERROR_COOLDOWN_SECONDS,
            wait_if_running=True,
            verify_boot=True,
        )
        save_fleet_state(bucket, state)
    return reconcile_fleet(bucket, state, tokens, usernames)


def print_fleet_status(
    bucket: BucketClient,
    state: dict[str, Any],
    tokens: list[str],
    usernames: dict[int, str],
) -> None:
    phase = str(state.get("phase", "idle"))
    run_tag = str(state.get("run_tag", "INITIAL"))
    print("=" * 80)
    print(f" TDV v2 AUTONOMOUS FLEET STATUS | Bucket: {bucket.bucket_id}")
    print(f" Phase: {phase} | Run Tag: {run_tag} | Target: {state.get('target_phase', 'n/a')}")
    print("=" * 80)

    if phase not in ("idle", "standby", "discovery"):
        try:
            done_c, claim_c, unclaim_c, total_c = DynamicTaskQueue(bucket, run_tag).get_global_progress()
            print(f"[Dynamic Queue] Done: {done_c}/{total_c} | In-Flight: {claim_c} | Unclaimed: {unclaim_c}")
        except Exception as exc:
            print(f"[Dynamic Queue] (manifest not yet published: {exc})")

    disc = state.get("discovery", {})
    print(f"\n[Phase 0 Discovery] Stored: {disc.get('status', 'IDLE')} | Acc: {disc.get('account_idx', 0)}")
    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        uname = usernames.get(acc_idx, "")
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        if tok and uname:
            dk = get_kernel_state(uname, DISCOVERY_KERNEL_SLUG, tok)
            if dk != "not_found":
                print(f"  Acc {acc_idx} ({uname}/{DISCOVERY_KERNEL_SLUG}): Kaggle={dk}")

    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        uname = usernames.get(acc_idx, "<unconfigured>")
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        print(f"\n[Account {acc_idx}: {uname}]")
        start_n = acc_idx * NODES_PER_KAGGLE_ACCOUNT
        for node_id in range(start_n, start_n + NODES_PER_KAGGLE_ACCOUNT):
            n_info = state.get("nodes", {}).get(str(node_id), {})
            b_status = n_info.get("status", "IDLE")
            retries = n_info.get("retries", 0)
            w_slug = get_worker_kernel_slug(node_id)
            live_k = get_kernel_state(uname, w_slug, tok) if tok and uname != "<unconfigured>" else "n/a"
            print(f"  Node {node_id:02d} ({w_slug:<14s}) | Bucket: {b_status:<10s} | Kaggle: {live_k:<10s} | Retries: {retries}")

    sb = state.get("standby", {})
    print(
        f"\n[Standby Relay Chain] Bucket: {sb.get('status', 'IDLE')} | Acc: {sb.get('account_idx', 'n/a')} | "
        f"Gen: {sb.get('generation', 0)} | Session: {sb.get('session_id', 'n/a')} | Next Weekly: {sb.get('next_weekly_utc', 'n/a')}"
    )
    for acc_idx in range(TOTAL_KAGGLE_ACCOUNTS):
        uname = usernames.get(acc_idx, "")
        tok = tokens[acc_idx] if acc_idx < len(tokens) else ""
        if tok and uname:
            sb_live = get_kernel_state(uname, STANDBY_KERNEL_SLUG, tok)
            print(f"  Acc {acc_idx} ({uname}/{STANDBY_KERNEL_SLUG}): Kaggle={sb_live}")
    print("=" * 80)


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 Autonomous Fleet Orchestrator")
    parser.add_argument("--status", action="store_true", help="Print full 4-account fleet & queue status")
    parser.add_argument("--start-initial", action="store_true", help="Start clean Day-1 Discovery -> INITIAL -> Standby Relay")
    parser.add_argument("--reconcile", action="store_true", help="Reconcile active phase & workers")
    parser.add_argument("--push-node", type=int, default=None, help="Force-push a single worker node (0..19)")
    parser.add_argument("--push-standby", action="store_true", help="Start Peer-to-Peer Standby Relay Chain")
    parser.add_argument("--callback-node", type=int, default=None)
    parser.add_argument("--callback-status", type=str, default=None)
    parser.add_argument("--callback-session-id", type=str, default="")
    parser.add_argument("--callback-account-idx", type=int, default=None)
    parser.add_argument("--force-weekly", action="store_true")
    parser.add_argument("--exchanges-filter", type=str, default="", help="Optional comma-separated exchange subset")
    parser.add_argument("--max-symbols-per-exchange", type=str, default="", help="Optional cap per exchange")
    args = parser.parse_args()

    bucket = BucketClient()
    tokens = load_kaggle_tokens()
    usernames = resolve_all_usernames(tokens)
    state = load_fleet_state(bucket)

    if args.start_initial:
        ok = start_discovery_cycle(
            bucket=bucket,
            tokens=tokens,
            usernames=usernames,
            target_phase="initial",
            run_tag="INITIAL",
            exchanges_filter=args.exchanges_filter,
            max_syms=args.max_symbols_per_exchange,
        )
        return 0 if ok else 1

    if args.callback_node is not None and args.callback_status:
        ok = handle_node_callback(
            node_id=args.callback_node,
            callback_status=args.callback_status,
            bucket=bucket,
            state=state,
            tokens=tokens,
            usernames=usernames,
            force_weekly=args.force_weekly,
        )
        return 0 if ok else 1

    if args.push_node is not None:
        ok = push_worker_node(args.push_node, state, tokens, usernames, wait_if_running=True, force_push=True, verify_boot=True)
        save_fleet_state(bucket, state)
        return 0 if ok else 1

    if args.push_standby:
        ok = launch_first_standby_in_relay_chain(bucket, state, tokens, usernames)
        return 0 if ok else 1

    if args.reconcile:
        ok = reconcile_fleet(bucket, state, tokens, usernames)
        return 0 if ok else 1

    print_fleet_status(bucket, state, tokens, usernames)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

