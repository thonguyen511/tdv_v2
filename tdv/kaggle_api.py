"""
Shared Kaggle Kernel Management & `'queued'`-Safe Boot Verification (`tdv/kaggle_api.py`).

Used by both `fleet_manager.py` (on GitHub Actions) and `tdv/standby_clock.py`
(inside Kaggle standby containers for peer-to-peer Kaggle-to-Kaggle standby relays).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import requests

from tdv.config import (
    BOOT_VERIFY_POLL_INTERVAL_SECONDS,
    BOOT_VERIFY_STABLE_SECONDS,
    BOOT_VERIFY_TIMEOUT_SECONDS,
    DEFAULT_ACCOUNT_USERNAMES,
    DEFAULT_GITHUB_REPO,
    DEFAULT_HF_BUCKET_ID,
    NODES_PER_KAGGLE_ACCOUNT,
    TOTAL_KAGGLE_ACCOUNTS,
)

KAGGLE_API_BASE = "https://www.kaggle.com/api/v1"

_SHADOWED_KAGGLE_ENV_KEYS = (
    "KAGGLE_API_V1_TOKEN",
    "KAGGLE_USER_SECRETS_TOKEN",
    "KAGGLE_USERNAME",
    "KAGGLE_KEY",
)


@contextmanager
def _scoped_kaggle_token(api_token: str) -> Iterator[None]:
    """
    Temporarily isolate `KAGGLE_API_TOKEN` from Kaggle container built-in env vars
    (notably `KAGGLE_API_V1_TOKEN`, which `kagglesdk.kaggle_env.get_access_token_from_env`
    reads BEFORE `KAGGLE_API_TOKEN` inside Kaggle notebooks and expires after several hours).
    """
    keys = ("KAGGLE_API_TOKEN", *_SHADOWED_KAGGLE_ENV_KEYS)
    saved = {k: os.environ.get(k) for k in keys}
    try:
        for k in _SHADOWED_KAGGLE_ENV_KEYS:
            os.environ.pop(k, None)
        os.environ["KAGGLE_API_TOKEN"] = api_token
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _clean_kaggle_cli_env(api_token: str) -> dict[str, str]:
    env = os.environ.copy()
    for k in _SHADOWED_KAGGLE_ENV_KEYS:
        env.pop(k, None)
    env["KAGGLE_API_TOKEN"] = api_token
    return env


def load_kaggle_tokens() -> list[str]:
    """Load `KAGGLE_TOKEN_0..3` from environment variables."""
    tokens = [
        os.environ.get(f"KAGGLE_TOKEN_{i}", "").strip()
        for i in range(TOTAL_KAGGLE_ACCOUNTS)
    ]
    if not any(tokens):
        single = os.environ.get("KAGGLE_API_TOKEN", "").strip()
        if single:
            tokens[0] = single
    return tokens


def get_account_index_for_node(node_id: int) -> int:
    return (int(node_id) // NODES_PER_KAGGLE_ACCOUNT) % TOTAL_KAGGLE_ACCOUNTS


def get_kaggle_username(api_token: str) -> str | None:
    if not api_token:
        return None
    headers = {"Authorization": f"Bearer {api_token}", "Accept": "application/json"}
    try:
        resp = requests.get(
            f"{KAGGLE_API_BASE}/kernels/list",
            headers=headers,
            params={"user": "true", "pageSize": 5},
            timeout=15,
        )
        if resp.status_code == 200:
            items = resp.json()
            if isinstance(items, list) and items:
                ref = items[0].get("ref", "")
                if "/" in ref:
                    return ref.split("/")[0]
    except Exception:
        pass
    return None


def resolve_all_usernames(tokens: list[str]) -> dict[int, str]:
    usernames: dict[int, str] = {}
    for idx, tok in enumerate(tokens):
        if tok:
            uname = (
                os.environ.get(f"KAGGLE_USERNAME_{idx}", "").strip()
                or DEFAULT_ACCOUNT_USERNAMES.get(idx)
                or get_kaggle_username(tok)
            )
            if uname:
                usernames[idx] = uname
    return usernames


def get_kernel_state(username: str, slug: str, api_token: str) -> str:
    """
    Query Kaggle for the live session status of `username/slug`.
    Returns one of: `"running"`, `"queued"`, `"complete"`, `"error"`,
    `"cancelacknowledged"`, `"cancelrequested"`, `"not_found"`, or `"unknown"`.
    """
    if not username or not api_token:
        return "unknown"

    with _scoped_kaggle_token(api_token):
        try:
            from kaggle.api.kaggle_api_extended import KaggleApi

            api = KaggleApi()
            api.authenticate()
            resp = api.kernels_status(f"{username}/{slug}")
            raw_status = str(getattr(resp, "status", "") or "").strip().lower()
            if "." in raw_status:
                raw_status = raw_status.split(".")[-1]
            if raw_status:
                return raw_status
        except ValueError as ve:
            msg = str(ve).lower()
            if "cannot access kernel" in msg or "403" in msg or "404" in msg or "not found" in msg:
                return "not_found"
        except (Exception, SystemExit) as exc:
            if "404" in str(exc) or "not found" in str(exc).lower():
                return "not_found"

    headers = {"Authorization": f"Bearer {api_token}", "Accept": "application/json"}
    for method in ("POST", "GET"):
        try:
            if method == "POST":
                r = requests.post(
                    f"{KAGGLE_API_BASE}/kernels/status",
                    headers=headers,
                    json={"userName": username, "kernelSlug": slug},
                    timeout=15,
                )
            else:
                r = requests.get(
                    f"{KAGGLE_API_BASE}/kernels/status",
                    headers=headers,
                    params={"userName": username, "kernelSlug": slug},
                    timeout=15,
                )
            if r.status_code == 200:
                data = r.json()
                status_val = str(data.get("status", "")).strip().lower()
                if "." in status_val:
                    status_val = status_val.split(".")[-1]
                if status_val:
                    return status_val
            if r.status_code == 404:
                return "not_found"
        except Exception:
            pass
    return "unknown"


def wait_until_kernel_not_running(
    username: str,
    slug: str,
    api_token: str,
    max_wait_seconds: int = 90,
    poll_interval: int = 8,
) -> str:
    deadline = time.time() + max_wait_seconds
    state = get_kernel_state(username, slug, api_token)
    while state in ("running", "queued", "cancelrequested") and time.time() < deadline:
        print(f"[KaggleAPI] Waiting for {username}/{slug} ('{state}') to stop...", flush=True)
        time.sleep(poll_interval)
        state = get_kernel_state(username, slug, api_token)
    return state


def verify_kernel_boot(
    username: str,
    slug: str,
    api_token: str,
    timeout_seconds: int = BOOT_VERIFY_TIMEOUT_SECONDS,
    stable_seconds: int = BOOT_VERIFY_STABLE_SECONDS,
    poll_interval: int = BOOT_VERIFY_POLL_INTERVAL_SECONDS,
    not_found_grace_seconds: int = 25,
    treat_complete_as_failure: bool = True,
) -> tuple[bool, str]:
    """
    `'queued'`-Safe Post-Push Boot Check:
      - Fails immediately on `"error"`, `"cancelacknowledged"`, `"cancelrequested"`,
        `"not_found"` (after grace), or unexpected early `"complete"`.
      - Passes once `"running"` for `stable_seconds`, OR if still healthy `"queued"` /
        `"running"` when `timeout_seconds` elapses (NEVER deleting healthy queued kernels!).
    """
    start_ts = time.time()
    deadline = start_ts + max(timeout_seconds, stable_seconds + poll_interval)
    running_since: float | None = None
    last_state = "unknown"

    initial_pause = min(poll_interval, 6)
    if initial_pause > 0:
        time.sleep(initial_pause)

    while time.time() < deadline:
        state = get_kernel_state(username, slug, api_token)
        last_state = state
        elapsed = time.time() - start_ts

        if state in ("error", "cancelacknowledged", "cancelrequested"):
            print(f"[KaggleAPI] Boot FAILED for {username}/{slug}: state='{state}' ({elapsed:.0f}s).", flush=True)
            return False, state

        if state == "complete":
            if treat_complete_as_failure:
                print(f"[KaggleAPI] Boot FAILED for {username}/{slug}: early 'complete' ({elapsed:.0f}s).", flush=True)
                return False, state
            return True, state

        if state == "not_found" and elapsed >= not_found_grace_seconds:
            print(f"[KaggleAPI] Boot FAILED for {username}/{slug}: 'not_found' after {elapsed:.0f}s.", flush=True)
            return False, state

        if state == "running":
            now = time.time()
            if running_since is None:
                running_since = now
            elif now - running_since >= stable_seconds:
                print(f"[KaggleAPI] Boot PASSED for {username}/{slug} (stable 'running').", flush=True)
                return True, "running"
        else:
            running_since = None

        rem = deadline - time.time()
        if rem <= 0:
            break
        time.sleep(min(poll_interval, rem))

    final_state = get_kernel_state(username, slug, api_token)
    if final_state in ("running", "queued"):
        print(
            f"[KaggleAPI] Boot ACCEPTED for {username}/{slug} (healthy state='{final_state}' after {timeout_seconds}s).",
            flush=True,
        )
        return True, final_state
    if final_state == "complete" and not treat_complete_as_failure:
        return True, "complete"

    print(f"[KaggleAPI] Boot FAILED for {username}/{slug}: final_state='{final_state}'.", flush=True)
    return False, final_state


def delete_kernel_if_exists(
    username: str,
    slug: str,
    api_token: str,
    wait_if_running: bool = False,
) -> bool:
    if not username or not api_token:
        return False
    k_state = (
        wait_until_kernel_not_running(username, slug, api_token, max_wait_seconds=60)
        if wait_if_running
        else get_kernel_state(username, slug, api_token)
    )
    if k_state == "not_found":
        return True

    try:
        from kagglesdk import KaggleClient
        from kagglesdk.kernels.types.kernels_api_service import (
            ApiCancelKernelSessionRequest,
            ApiDeleteKernelRequest,
            ApiGetKernelRequest,
        )

        client = KaggleClient(api_token=api_token)
        if k_state in ("running", "queued"):
            try:
                gk = ApiGetKernelRequest()
                gk.user_name = username
                gk.kernel_slug = slug
                k_obj = client.kernels.kernels_api_client.get_kernel(gk)
                sid = getattr(k_obj, "kernel_session_id", None) or getattr(
                    getattr(k_obj, "metadata", None), "current_running_version_id", None
                )
                if sid:
                    creq = ApiCancelKernelSessionRequest()
                    creq.kernel_session_id = int(sid)
                    client.kernels.kernels_api_client.cancel_kernel_session(creq)
                    time.sleep(3)
            except Exception:
                pass

        req = ApiDeleteKernelRequest()
        req.user_name = username
        req.kernel_slug = slug
        client.kernels.kernels_api_client.delete_kernel(req)
        print(f"[KaggleAPI] Deleted kernel {username}/{slug} (was '{k_state}').", flush=True)
        return True
    except Exception as exc:
        if "404" in str(exc) or "not found" in str(exc).lower():
            return True

    env = _clean_kaggle_cli_env(api_token)
    try:
        res = subprocess.run(
            ["kaggle", "kernels", "delete", "-y", f"{username}/{slug}"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if res.returncode == 0 or "404" in (res.stdout + res.stderr):
            return True
    except Exception:
        pass
    return False


def push_kaggle_kernel(
    username: str,
    slug: str,
    title: str,
    script_code: str,
    api_token: str,
    max_attempts: int = 3,
) -> bool:
    """Push a private CPU+Internet Python script kernel to Kaggle."""
    expected_slug = re.sub(r"[^a-z0-9]+", "-", title.strip().lower()).strip("-")
    if expected_slug != slug:
        raise ValueError(
            f"Kaggle title/slug mismatch: title={title!r} slugifies to {expected_slug!r} != slug={slug!r}"
        )
    with tempfile.TemporaryDirectory(prefix=f"kgl2_{slug}_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        code_file = f"{slug}.py"
        (tmp_path / code_file).write_text(script_code, encoding="utf-8")
        metadata = {
            "id": f"{username}/{slug}",
            "title": title,
            "code_file": code_file,
            "language": "python",
            "kernel_type": "script",
            "is_private": "true",
            "enable_gpu": "false",
            "enable_tpu": "false",
            "enable_internet": "true",
            "dataset_sources": [],
            "competition_sources": [],
            "kernel_sources": [],
            "model_sources": [],
        }
        (tmp_path / "kernel-metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")

        for attempt in range(1, max_attempts + 1):
            with _scoped_kaggle_token(api_token):
                try:
                    from kaggle.api.kaggle_api_extended import KaggleApi

                    api = KaggleApi()
                    api.authenticate()
                    resp = api.kernels_push(str(tmp_path))
                    if not getattr(resp, "error", None):
                        url = getattr(resp, "url", f"https://www.kaggle.com/code/{username}/{slug}")
                        print(f"[KaggleAPI] Pushed {username}/{slug} -> {url}", flush=True)
                        return True
                except (Exception, SystemExit):
                    pass

            env = _clean_kaggle_cli_env(api_token)
            res = subprocess.run(
                ["kaggle", "kernels", "push", "-p", str(tmp_path)],
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
            )
            if res.returncode == 0:
                print(f"[KaggleAPI] Pushed {username}/{slug}: {res.stdout.strip()}", flush=True)
                return True
            print(
                f"[KaggleAPI] Push attempt {attempt}/{max_attempts} failed for {username}/{slug}: "
                f"{res.stdout} {res.stderr}",
                flush=True,
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
        return False


def build_standby_runner_script(
    account_idx: int,
    session_id: str,
    generation: int,
    tokens: list[str] | None = None,
) -> str:
    """
    Generate the private self-bootstrapping script for `tdv-standby` carrying all 4
    `KAGGLE_TOKEN_0..3` tokens so each Kaggle standby container directly activates
    the next Kaggle standby peer-to-peer with ZERO mid-week GitHub Actions calls!
    """
    gh_pat = os.environ.get("GH_PAT", "").strip()
    gh_repo = os.environ.get("GITHUB_REPO", DEFAULT_GITHUB_REPO).strip()
    hf_token = os.environ.get("HF_TOKEN", "").strip()
    hf_bucket = os.environ.get("HF_BUCKET_ID", DEFAULT_HF_BUCKET_ID).strip()
    k_toks = tokens if tokens is not None else load_kaggle_tokens()
    while len(k_toks) < TOTAL_KAGGLE_ACCOUNTS:
        k_toks.append("")

    return f'''import os
import shutil
import subprocess
import sys
import traceback

for _k in ("KAGGLE_API_V1_TOKEN", "KAGGLE_USER_SECRETS_TOKEN", "KAGGLE_USERNAME", "KAGGLE_KEY"):
    os.environ.pop(_k, None)

os.environ["HF_HOME"] = "/tmp/hf_cache"
os.environ["GH_PAT"] = {json.dumps(gh_pat)}
os.environ["GITHUB_REPO"] = {json.dumps(gh_repo)}
os.environ["HF_TOKEN"] = {json.dumps(hf_token)}
os.environ["HF_BUCKET_ID"] = {json.dumps(hf_bucket)}
os.environ["KAGGLE_TOKEN_0"] = {json.dumps(k_toks[0])}
os.environ["KAGGLE_TOKEN_1"] = {json.dumps(k_toks[1])}
os.environ["KAGGLE_TOKEN_2"] = {json.dumps(k_toks[2])}
os.environ["KAGGLE_TOKEN_3"] = {json.dumps(k_toks[3])}
os.environ["STANDBY_ACCOUNT_IDX"] = "{int(account_idx)}"
os.environ["STANDBY_SESSION_ID"] = {json.dumps(session_id)}
os.environ["STANDBY_GENERATION"] = "{int(generation)}"

print("=== [TDV v2 Standby Relay] Booting Account {int(account_idx)} (Session {session_id}, Gen {int(generation)}) ===", flush=True)

repo_dir = "/tmp/tdv_v2_repo"
exit_code = 1
try:
    subprocess.run(
        [
            sys.executable, "-m", "pip", "install", "-q", "--upgrade",
            "kaggle>=2.0.0", "six", "requests", "huggingface_hub>=1.5.0",
        ],
        check=True,
    )
    if os.path.exists(repo_dir):
        shutil.rmtree(repo_dir, ignore_errors=True)

    clone_url = f"https://{{os.environ['GH_PAT']}}@github.com/{gh_repo}.git" if os.environ.get("GH_PAT") else "https://github.com/{gh_repo}.git"
    subprocess.run(["git", "clone", "--depth", "1", clone_url, repo_dir], check=True)

    proc = subprocess.run([sys.executable, "-u", "-m", "tdv.standby_clock"], cwd=repo_dir)
    exit_code = proc.returncode
except Exception as exc:
    print(f"[TDV v2 Standby Relay] Fatal bootstrap error: {{exc}}", flush=True)
    traceback.print_exc()
    exit_code = 1
finally:
    shutil.rmtree(repo_dir, ignore_errors=True)
    shutil.rmtree("/tmp/hf_cache", ignore_errors=True)

sys.exit(exit_code)
'''

