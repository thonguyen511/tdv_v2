"""
Zero-Cron Direct Kaggle-to-Kaggle Standby Relay Chain (`tdv.standby_clock`).

Architecture:
1. Peer-to-Peer Kaggle Relay (`Standby 0 -> Standby 1 -> Standby 2 -> Standby 3 -> Standby 0`):
   - Each Kaggle standby session sleeps at most `39,600s` (`11h 00m`, leaving a `60m`
     in-container relay margin, with early `30m` handoff near Monday `00:00 UTC`).
   - When `wait_seconds > 39,600s` (or on `SIGTERM` preemption before Monday), the
     current standby directly pushes the next `tdv-standby` (`generation + 1`) to
     `(account_idx + 1) % 4` via Kaggle API — ZERO mid-week GitHub Actions calls!
2. Monotonic `(generation, session_ts)` Split-Brain Guard & Sibling Cleanup:
   - On boot, checks `control/state.json`: exits `0` immediately if `phase != "standby"`
     or superseded by a newer `(generation, session_ts)` `RUNNING` leader.
   - Self-registers as `RUNNING` in `control/state.json` and deletes `complete`/`error`
     `tdv-standby` kernels on the other 3 Kaggle accounts.
3. `'queued'`-Safe Failover:
   - Fails over across accounts `(account_idx + offset) % 4` ONLY on `"error"`,
     `"cancelacknowledged"`, or `"not_found"` — NEVER deleting healthy `"queued"` kernels!
4. Final Standby -> Direct GitHub REST API (`TRIGGER_WEEKLY`) + Outage Self-Heal:
   - Strictly the final standby in the sequence sleeps until Monday `00:00:05 UTC`
     (or `0s` immediately if overdue) and calls GitHub REST API `TRIGGER_WEEKLY`,
     confirming `state["phase"] != "standby"`. If GitHub experiences a rare multi-minute
     outage, relays to one more Kaggle standby which immediately retries `TRIGGER_WEEKLY`.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tdv.bucket import BucketClient
from tdv.callback import send_github_callback
from tdv.config import (
    BUCKET_STATE_PATH,
    STANDBY_CALLBACK_NODE_ID,
    STANDBY_KERNEL_SLUG,
    STANDBY_KERNEL_TITLE,
    STANDBY_SLEEP_BUDGET_SECONDS,
    TOTAL_KAGGLE_ACCOUNTS,
    compute_next_monday_utc,
    compute_weekly_run_tag,
)
from tdv.kaggle_api import (
    build_standby_runner_script,
    delete_kernel_if_exists,
    get_kernel_state,
    load_kaggle_tokens,
    push_kaggle_kernel,
    resolve_all_usernames,
    verify_kernel_boot,
)


def parse_session_ts(session_id: str) -> int:
    parts = str(session_id or "").strip().split("_")
    for p in parts[2:]:
        if p.isdigit():
            return int(p)
    return 0


def parse_iso_utc(raw: Any) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def is_weekly_due(now_utc: datetime, state: dict[str, Any]) -> tuple[bool, datetime]:
    """Return `(is_due_now, target_monday_utc)`."""
    sb = state.get("standby") or {}
    next_weekly_dt = parse_iso_utc(sb.get("next_weekly_utc"))
    if next_weekly_dt is None:
        next_weekly_dt = compute_next_monday_utc(now_utc)

    expected_monday_tag = compute_weekly_run_tag(next_weekly_dt)
    current_week_tag = compute_weekly_run_tag(now_utc)
    stored_run_tag = str(state.get("run_tag", ""))

    if now_utc >= next_weekly_dt and stored_run_tag not in (expected_monday_tag, current_week_tag):
        return True, next_weekly_dt
    return False, next_weekly_dt


def cleanup_retired_sibling_standbys(
    my_account_idx: int,
    tokens: list[str],
    usernames: dict[int, str],
) -> None:
    """Delete finished/crashed `tdv-v2-standby` kernels on the other 3 Kaggle accounts."""
    for acc in range(TOTAL_KAGGLE_ACCOUNTS):
        if acc == my_account_idx:
            continue
        tok = tokens[acc] if acc < len(tokens) else ""
        uname = usernames.get(acc, "")
        if not tok or not uname:
            continue
        st = get_kernel_state(uname, STANDBY_KERNEL_SLUG, tok)
        if st in ("complete", "error", "cancelacknowledged"):
            delete_kernel_if_exists(uname, STANDBY_KERNEL_SLUG, tok, wait_if_running=False)


def relay_to_next_kaggle_standby(
    bucket: BucketClient,
    my_account_idx: int,
    my_generation: int,
    tokens: list[str],
    usernames: dict[int, str],
) -> bool:
    """
    Directly activate the next `tdv-v2-standby` (`my_generation + 1`) on Kaggle
    round-robin `(my_account_idx + 1) % 4` with `'queued'`-safe boot verification.
    """
    next_gen = int(my_generation) + 1
    slug = STANDBY_KERNEL_SLUG
    title = STANDBY_KERNEL_TITLE

    # Re-read latest state first: if weekly already started, abort relay!
    latest_state = bucket.read_json(BUCKET_STATE_PATH, default={})
    if latest_state.get("phase") != "standby":
        print(f"[StandbyRelay] Phase is already '{latest_state.get('phase')}'; skipping standby relay.", flush=True)
        return True

    for offset in range(1, TOTAL_KAGGLE_ACCOUNTS + 1):
        cand_acc = (int(my_account_idx) + offset) % TOTAL_KAGGLE_ACCOUNTS
        if cand_acc == my_account_idx and offset < TOTAL_KAGGLE_ACCOUNTS:
            continue
        tok = tokens[cand_acc] if cand_acc < len(tokens) else ""
        uname = usernames.get(cand_acc, "")
        if not tok or not uname:
            continue

        if cand_acc != my_account_idx:
            cur_k = get_kernel_state(uname, slug, tok)
            if cur_k != "not_found":
                delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)

        now_ts = int(time.time()) + offset
        new_sid = f"sb_{cand_acc}_{now_ts}_g{next_gen}"
        script_code = build_standby_runner_script(
            account_idx=cand_acc,
            session_id=new_sid,
            generation=next_gen,
            tokens=tokens,
        )

        # Persist pending successor BEFORE push so zero orphan window exists!
        state = bucket.read_json(BUCKET_STATE_PATH, default={})
        if state.get("phase") != "standby":
            return True
        sb = state.setdefault("standby", {})
        sb["pending_account_idx"] = cand_acc
        sb["pending_username"] = uname
        sb["pending_session_id"] = new_sid
        sb["pending_generation"] = next_gen
        sb["updated_at"] = datetime.now(timezone.utc).isoformat()
        bucket.write_json(BUCKET_STATE_PATH, state)

        print(
            f"[StandbyRelay] Pushing successor {uname}/{slug} "
            f"(acc={cand_acc}, sid={new_sid}, gen={next_gen})...",
            flush=True,
        )
        pushed = push_kaggle_kernel(uname, slug, title, script_code, tok)
        if not pushed:
            continue

        boot_ok, boot_state = verify_kernel_boot(
            username=uname,
            slug=slug,
            api_token=tok,
            treat_complete_as_failure=True,
        )
        if not boot_ok:
            print(
                f"[StandbyRelay] Candidate Account {cand_acc} ({uname}/{slug}) failed boot "
                f"('{boot_state}'); deleting and failing over to next account...",
                flush=True,
            )
            if cand_acc != my_account_idx:
                delete_kernel_if_exists(uname, slug, tok, wait_if_running=False)
            continue

        print(
            f"[StandbyRelay] Relay SUCCEEDED -> Account {cand_acc} ({uname}/{slug}, "
            f"state='{boot_state}', sid={new_sid}, gen={next_gen})!",
            flush=True,
        )
        return True

    print("[StandbyRelay] CRITICAL: Failed to relay tdv-standby across all 4 Kaggle accounts!", flush=True)
    return False


def trigger_weekly_on_github_with_confirmation(
    bucket: BucketClient,
    session_id: str,
    account_idx: int,
    generation: int,
    is_interrupted_fn,
    attempts: int = 3,
    confirm_wait_sec: int = 150,
) -> bool:
    """
    Final Standby Link: dispatch `TRIGGER_WEEKLY` directly to GitHub REST API and
    poll `control/state.json` until `phase != "standby"`.
    """
    extra = {
        "session_id": session_id,
        "account_idx": account_idx,
        "generation": generation,
    }
    for attempt in range(1, attempts + 1):
        send_github_callback(
            node_id=STANDBY_CALLBACK_NODE_ID,
            status="TRIGGER_WEEKLY",
            phase="weekly",
            extra_payload=extra,
        )
        deadline = time.time() + confirm_wait_sec
        while time.time() < deadline and not is_interrupted_fn():
            time.sleep(min(15.0, max(1.0, deadline - time.time())))
            st = bucket.read_json(BUCKET_STATE_PATH, default={})
            if st.get("phase") and st.get("phase") != "standby":
                print(
                    f"[StandbyRelay] Weekly trigger CONFIRMED! Fleet transitioned to phase='{st.get('phase')}'.",
                    flush=True,
                )
                return True
        print(
            f"[StandbyRelay] Attempt {attempt}/{attempts}: control/state.json still in 'standby' after {confirm_wait_sec}s...",
            flush=True,
        )
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="TDV v2 Peer-to-Peer Kaggle Standby Relay")
    parser.add_argument(
        "--sleep-budget",
        type=int,
        default=int(os.environ.get("STANDBY_MAX_SECONDS", str(STANDBY_SLEEP_BUDGET_SECONDS))),
    )
    args = parser.parse_args()

    bucket = BucketClient()
    tokens = load_kaggle_tokens()
    usernames = resolve_all_usernames(tokens)

    raw_acc = os.environ.get("STANDBY_ACCOUNT_IDX", "0").strip()
    account_idx = int(raw_acc) if raw_acc.isdigit() else 0
    generation = int(os.environ.get("STANDBY_GENERATION", "1") or "1")
    session_id = os.environ.get("STANDBY_SESSION_ID", "").strip() or f"sb_{account_idx}_{int(time.time())}_g{generation}"
    my_ts = parse_session_ts(session_id)

    interrupted = False

    def _on_signal(signum: int, _frame: object) -> None:
        nonlocal interrupted
        print(f"[StandbyRelay] Received signal {signum}; waking up...", flush=True)
        interrupted = True

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    # 1. Split-brain & phase check on boot
    state = bucket.read_json(BUCKET_STATE_PATH, default={})
    if state.get("phase") != "standby":
        print(f"[StandbyRelay] Fleet phase is '{state.get('phase')}' (not 'standby'). Exiting cleanly.", flush=True)
        return 0

    sb = state.setdefault("standby", {})
    stored_gen = int(sb.get("generation", 0) or 0)
    stored_ts = parse_session_ts(str(sb.get("session_id", "")))
    if (generation, my_ts) < (stored_gen, stored_ts) and sb.get("status") == "RUNNING":
        print(
            f"[StandbyRelay] Superseded by newer RUNNING standby (stored gen={stored_gen}, sid={sb.get('session_id')}). Exiting.",
            flush=True,
        )
        return 0

    # 2. Self-register as authoritative active standby & clean retired sibling standbys
    now_utc = datetime.now(timezone.utc)
    if not parse_iso_utc(sb.get("next_weekly_utc")):
        sb["next_weekly_utc"] = compute_next_monday_utc(now_utc).isoformat()
    sb["status"] = "RUNNING"
    sb["account_idx"] = account_idx
    sb["username"] = usernames.get(account_idx, "")
    sb["session_id"] = session_id
    sb["generation"] = generation
    sb["booted_at"] = now_utc.isoformat()
    sb["updated_at"] = now_utc.isoformat()
    bucket.write_json(BUCKET_STATE_PATH, state)

    cleanup_retired_sibling_standbys(account_idx, tokens, usernames)

    # 3. Compute exact remaining seconds until Monday 00:00:00 UTC
    due_now, next_monday_dt = is_weekly_due(now_utc, state)
    wait_seconds = 0.0 if due_now else max(0.0, (next_monday_dt - now_utc).total_seconds())

    print(
        f"=================================================================\n"
        f" [TDV v2 PEER-TO-PEER STANDBY RELAY]\n"
        f" Account     : {account_idx} ({usernames.get(account_idx, 'n/a')}) | Gen: {generation}\n"
        f" Session ID  : {session_id}\n"
        f" Current UTC : {now_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        f" Next Monday : {next_monday_dt.strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        f" Remaining   : {wait_seconds:.0f}s ({wait_seconds / 3600:.2f} hours)\n"
        f"=================================================================",
        flush=True,
    )

    # Branch A: Intermediate Standby Hop -> Sleep <= 11h and relay directly to next Kaggle account!
    if wait_seconds > args.sleep_budget:
        sleep_s = args.sleep_budget
        if wait_seconds < args.sleep_budget + 1800:
            sleep_s = max(60, int(wait_seconds) - 1800)

        print(
            f"[StandbyRelay] Intermediate hop: sleeping {sleep_s}s ({sleep_s / 3600:.2f}h) "
            f"then relaying directly to Kaggle Account {(account_idx + 1) % TOTAL_KAGGLE_ACCOUNTS}...",
            flush=True,
        )
        slept = 0
        while slept < sleep_s and not interrupted:
            step = min(30, sleep_s - slept)
            time.sleep(step)
            slept += step

        # Re-check if due right after waking (e.g. if SIGTERM arrived at Monday boundary)
        now_wake = datetime.now(timezone.utc)
        latest_st = bucket.read_json(BUCKET_STATE_PATH, default={})
        if latest_st.get("phase") != "standby":
            return 0
        due_after, _ = is_weekly_due(now_wake, latest_st)
        if not due_after:
            ok = relay_to_next_kaggle_standby(bucket, account_idx, generation, tokens, usernames)
            return 0 if ok else 1

    # Branch B: Final Standby Hop -> Sleep to Monday 00:00:05 UTC & Trigger GitHub API Directly!
    final_sleep = max(0, int(wait_seconds) + 5) if wait_seconds > 0 else 0
    if final_sleep > 0:
        print(f"[StandbyRelay] Final hop: sleeping {final_sleep}s until Monday 00:00:05 UTC...", flush=True)
        slept = 0
        while slept < final_sleep and not interrupted:
            step = min(20, final_sleep - slept)
            time.sleep(step)
            slept += step

    if interrupted:
        now_int = datetime.now(timezone.utc)
        st_int = bucket.read_json(BUCKET_STATE_PATH, default={})
        if st_int.get("phase") != "standby":
            return 0
        due_int, _ = is_weekly_due(now_int, st_int)
        if not due_int:
            # Preempted mid-sleep before Monday -> immediately relay to next Kaggle standby!
            ok = relay_to_next_kaggle_standby(bucket, account_idx, generation, tokens, usernames)
            return 0 if ok else 1

    print("[StandbyRelay] Firing TRIGGER_WEEKLY to GitHub REST API!", flush=True)
    confirmed = trigger_weekly_on_github_with_confirmation(
        bucket=bucket,
        session_id=session_id,
        account_idx=account_idx,
        generation=generation,
        is_interrupted_fn=lambda: interrupted,
    )
    if confirmed or interrupted:
        return 0

    # GitHub outage self-heal: relay to one more Kaggle standby which will immediately retry TRIGGER_WEEKLY!
    print(
        "[StandbyRelay] GitHub Actions did not confirm TRIGGER_WEEKLY transition; "
        "self-healing by relaying to next Kaggle standby for immediate retry!",
        flush=True,
    )
    ok = relay_to_next_kaggle_standby(bucket, account_idx, generation, tokens, usernames)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

