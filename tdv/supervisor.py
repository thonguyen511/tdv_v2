"""
11h 45m (42,300s) Supervisor & Atomic Exit Receipt Writer (`tdv.supervisor`).

Supports:
- `--phase discovery` (`tdv.phase0_discovery` -> `DISCOVERY_DONE` / `AUTH_FAILED` / `ERROR`)
- `--phase initial`   (`tdv.phase1_initial`   -> `DONE` / `TIMEOUT` / `RATE_LIMITED` / `AUTH_FAILED` / `ERROR`)
- `--phase weekly`    (`tdv.phase2_weekly`    -> `DONE` / `TIMEOUT` / `RATE_LIMITED` / `AUTH_FAILED` / `ERROR`)

Uploads atomic per-node exit receipt `control/nodes/node_{id}.json` (or `discovery.json`)
to the HF Bucket BEFORE calling `send_github_callback` so zero callback state is ever lost.
"""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tdv.bucket import BucketClient
from tdv.callback import send_github_callback
from tdv.config import (
    BUCKET_STATE_PATH,
    DEFAULT_TIMEOUT_SECONDS,
    DISCOVERY_NOTEBOOK_ID,
    EXIT_AUTH_FAILED,
    EXIT_OK,
    EXIT_RATE_LIMITED,
    get_node_receipt_bucket_path,
    get_repo_root,
    get_staging_root,
)
from tdv.task_queue import DynamicTaskQueue


def _resolve_active_phase(explicit_phase: str | None) -> tuple[str, str]:
    """Determine `(phase_mode, run_tag)` where `phase_mode` is `'discovery' | 'initial' | 'weekly'`."""
    week_env = os.environ.get("WEEK_TAG", "").strip()
    if explicit_phase and explicit_phase.lower() in ("discovery", "initial", "weekly"):
        mode = explicit_phase.lower()
        if mode == "discovery":
            return "discovery", (week_env or "INITIAL")
        return mode, ("INITIAL" if mode == "initial" else week_env)

    env_phase = os.environ.get("PIPELINE_PHASE", "").strip().lower()
    if env_phase in ("discovery", "initial", "weekly"):
        if env_phase == "discovery":
            return "discovery", (week_env or "INITIAL")
        return env_phase, ("INITIAL" if env_phase == "initial" else week_env)

    try:
        bucket = BucketClient()
        state = bucket.read_json(BUCKET_STATE_PATH, default={"phase": "initial"})
        raw_phase = str(state.get("phase", "initial")).strip()
        if raw_phase.lower() == "discovery":
            return "discovery", str(state.get("run_tag", week_env or "INITIAL"))
        if raw_phase.upper().startswith("WEEK_"):
            return "weekly", raw_phase.upper()
        if raw_phase.lower() == "weekly":
            return "weekly", str(state.get("run_tag", week_env))
    except Exception as exc:
        print(f"[Supervisor] Could not read {BUCKET_STATE_PATH} ({exc}); defaulting to initial.", flush=True)

    return "initial", "INITIAL"


def _cleanup_kaggle_working() -> None:
    try:
        staging = get_staging_root()
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
    except Exception:
        pass

    kw = Path("/kaggle/working")
    if kw.exists():
        for child in kw.iterdir():
            if child.name.startswith("__notebook") or child.name.endswith(".ipynb"):
                continue
            try:
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
                else:
                    child.unlink(missing_ok=True)
            except Exception:
                pass


def _write_exit_receipt_and_release_claims(
    notebook_id: int,
    phase_mode: str,
    run_tag: str,
    callback_status: str,
) -> None:
    if not os.environ.get("HF_TOKEN", "").strip():
        return
    try:
        bucket = BucketClient()
        if phase_mode != "discovery" and run_tag:
            DynamicTaskQueue(bucket=bucket, run_tag=run_tag).release_all_node_claims(notebook_id)
        receipt_path = get_node_receipt_bucket_path(
            "discovery" if phase_mode == "discovery" else notebook_id
        )
        bucket.write_json(
            receipt_path,
            {
                "node_id": int(notebook_id),
                "phase_mode": phase_mode,
                "run_tag": run_tag,
                "status": callback_status,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    except Exception as exc:
        print(f"[Supervisor] Warning writing exit receipt: {exc}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 11h 45m Node Supervisor")
    parser.add_argument("--notebook-id", type=int, default=int(os.environ.get("NOTEBOOK_ID", "0")))
    parser.add_argument("--phase", type=str, default=None, help="'discovery', 'initial', or 'weekly'")
    parser.add_argument("--timeout", type=int, default=int(os.environ.get("TIMEOUT_SECONDS", str(DEFAULT_TIMEOUT_SECONDS))))
    parser.add_argument("--start-delay", type=int, default=int(os.environ.get("START_DELAY_SECONDS", "0")))
    parser.add_argument("--max-chunks", type=int, default=None)
    args = parser.parse_args()

    if args.start_delay > 0:
        print(f"[Supervisor] Cooldown delay: sleeping {args.start_delay}s before starting Node {args.notebook_id}...", flush=True)
        time.sleep(args.start_delay)

    phase_mode, run_tag = _resolve_active_phase(args.phase)
    if phase_mode == "discovery":
        target_module = "tdv.phase0_discovery"
        cb_node_id = DISCOVERY_NOTEBOOK_ID
        cmd = [sys.executable, "-m", target_module, "--run-tag", run_tag or "INITIAL"]
    elif phase_mode == "initial":
        target_module = "tdv.phase1_initial"
        cb_node_id = int(args.notebook_id)
        cmd = [sys.executable, "-m", target_module, "--notebook-id", str(cb_node_id)]
        if args.max_chunks is not None:
            cmd.extend(["--max-chunks", str(args.max_chunks)])
    else:
        target_module = "tdv.phase2_weekly"
        cb_node_id = int(args.notebook_id)
        cmd = [sys.executable, "-m", target_module, "--notebook-id", str(cb_node_id)]
        if run_tag.startswith("WEEK_"):
            cmd.extend(["--run-tag", run_tag])
        if args.max_chunks is not None:
            cmd.extend(["--max-chunks", str(args.max_chunks)])

    effective_timeout = args.timeout
    if args.timeout == DEFAULT_TIMEOUT_SECONDS and "TIMEOUT_SECONDS" not in os.environ and phase_mode != "discovery":
        effective_timeout = max(3600, args.timeout - (int(cb_node_id) * 60))

    print(
        f"=================================================================\n"
        f" [SUPERVISOR] Node {cb_node_id} | Phase: {phase_mode.upper()} ({run_tag})\n"
        f" Watchdog Limit: {effective_timeout}s ({effective_timeout / 3600:.2f} hours)\n"
        f" Command: {' '.join(cmd)}\n"
        f"=================================================================",
        flush=True,
    )

    repo_root = get_repo_root()
    start_time = time.time()
    process = subprocess.Popen(cmd, cwd=str(repo_root))
    callback_status = "ERROR"

    try:
        while True:
            retcode = process.poll()
            if retcode is not None:
                if retcode == EXIT_OK:
                    callback_status = "DISCOVERY_DONE" if phase_mode == "discovery" else "DONE"
                elif retcode == EXIT_RATE_LIMITED:
                    callback_status = "RATE_LIMITED"
                elif retcode == EXIT_AUTH_FAILED:
                    callback_status = "AUTH_FAILED"
                else:
                    callback_status = "DISCOVERY_ERROR" if phase_mode == "discovery" else "ERROR"
                print(f"\n[Supervisor] Child exited {retcode} ({callback_status}).", flush=True)
                break

            elapsed = time.time() - start_time
            if elapsed >= effective_timeout:
                print(f"\n[Supervisor] Watchdog ({effective_timeout}s) reached! Terminating child cleanly...", flush=True)
                try:
                    process.send_signal(signal.SIGTERM)
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                callback_status = "TIMEOUT"
                break

            time.sleep(5)
    except KeyboardInterrupt:
        try:
            process.terminate()
        except Exception:
            pass
        callback_status = "TIMEOUT"

    _write_exit_receipt_and_release_claims(
        notebook_id=cb_node_id,
        phase_mode=phase_mode,
        run_tag=run_tag,
        callback_status=callback_status,
    )
    _cleanup_kaggle_working()
    send_github_callback(
        node_id=cb_node_id,
        status=callback_status,
        phase=run_tag or phase_mode,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
