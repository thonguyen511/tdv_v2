"""
TradingView 21-Slot JWT Lifecycle Manager (`control/jwt/node_{0..20}.json.enc`).

Slots:
- `node_0 .. node_19`: Primary accounts for Worker Nodes `0..19`
- `node_20`: Dedicated primary account for `Phase 0: tdv-discovery` + spare failover slot

Resolution chain per slot:
1. In-memory unexpired JWT (`exp > now + safety_margin`, `user_id > 0`).
2. Encrypted HF Bucket record `control/jwt/node_{i}.json.enc` unexpired JWT.
3. Cookie exchange (`sessionid` + `sessionid_sign` -> fresh `auth_token` JWT).
4. Lightweight HTTP sign-in (`POST /accounts/signin/` with `TV_LOGIN_PASSWORD` / `email:password`,
   stopping immediately without retrying if a CAPTCHA gate is reported).
5. Fallback across all remaining `21` account slots `(slot + offset) % 21`.
6. Never returns `unauthorized_user_token`; raises `TVAuthError` on total failure.
"""

from __future__ import annotations

import base64
import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable

import requests

from tdv.bucket import BucketClient
from tdv.config import TOTAL_JWT_SLOTS, get_jwt_bucket_path
from tdv.crypto import decrypt_json, derive_key, encrypt_json

JWT_EXPIRY_SAFETY_MARGIN_SECONDS = 900  # Refresh when <= 15 minutes remaining


class TVAuthError(RuntimeError):
    """Raised when a valid authenticated TradingView JWT cannot be obtained."""


def decode_jwt_payload(jwt_token: str) -> dict[str, Any]:
    """Decode the JSON payload of a JWT without external dependencies."""
    if not jwt_token or jwt_token == "unauthorized_user_token":
        return {}
    parts = jwt_token.strip().split(".")
    if len(parts) != 3:
        return {}
    payload_b64 = parts[1]
    pad = "=" * ((4 - len(payload_b64) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode((payload_b64 + pad).encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def is_jwt_alive(
    jwt_token: str | None,
    safety_margin_seconds: int = JWT_EXPIRY_SAFETY_MARGIN_SECONDS,
    now_ts: float | None = None,
) -> tuple[bool, dict[str, Any]]:
    """Return `(is_valid, payload)` iff `user_id > 0` and `exp > now + safety_margin_seconds`."""
    if not jwt_token or jwt_token == "unauthorized_user_token":
        return False, {}
    payload = decode_jwt_payload(jwt_token)
    if not payload:
        return False, {}
    user_id = payload.get("user_id")
    exp = payload.get("exp")
    if not isinstance(user_id, int) or user_id <= 0:
        return False, payload
    now = now_ts if now_ts is not None else time.time()
    if not isinstance(exp, (int, float)) or exp <= (now + safety_margin_seconds):
        return False, payload
    return True, payload


def extract_jwt_from_cookies(
    sessionid: str,
    sessionid_sign: str = "",
    timeout: int = 20,
) -> str | None:
    """Exchange `sessionid` (+ `sessionid_sign`) cookies for a fresh `auth_token` JWT."""
    if not sessionid:
        return None
    cookie_parts = [f"sessionid={sessionid}"]
    if sessionid_sign:
        cookie_parts.append(f"sessionid_sign={sessionid_sign}")
    headers = {
        "Cookie": "; ".join(cookie_parts),
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    }
    try:
        resp = requests.get("https://www.tradingview.com/", headers=headers, timeout=timeout)
        if resp.status_code != 200:
            return None
        match = re.search(r'"auth_token"\s*:\s*"([^"]+)"', resp.text)
        if not match:
            return None
        token = match.group(1).strip()
        alive, _ = is_jwt_alive(token, safety_margin_seconds=60)
        return token if alive else None
    except Exception as exc:
        print(f"[JWTManager] Cookie exchange HTTP error: {exc}", flush=True)
        return None


def http_signin_and_extract(
    email: str,
    password: str,
    timeout: int = 20,
) -> dict[str, str] | None:
    """
    Lightweight HTTP `POST https://www.tradingview.com/accounts/signin/` fallback when
    a saved `sessionid` cookie expires. Stops immediately without retrying if gated by CAPTCHA.
    """
    if not email or not password:
        return None
    sess = requests.Session()
    headers = {
        "Origin": "https://www.tradingview.com",
        "Referer": "https://www.tradingview.com/",
        "X-Requested-With": "XMLHttpRequest",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    }
    try:
        resp = sess.post(
            "https://www.tradingview.com/accounts/signin/",
            headers=headers,
            data={"username": email, "password": password, "remember": "on"},
            timeout=timeout,
        )
        try:
            body = resp.json()
        except Exception:
            body = {}
        err_code = str(body.get("code") or body.get("error") or "").lower()
        if "captcha" in err_code or "recaptcha" in err_code:
            print(f"[JWTManager] CAPTCHA required on HTTP signin for {email}; skipping without retry.", flush=True)
            return None

        cookies = sess.cookies.get_dict()
        sid = cookies.get("sessionid", "")
        sid_sign = cookies.get("sessionid_sign", "")
        if not sid:
            return None

        jwt_tok = extract_jwt_from_cookies(sid, sid_sign, timeout=timeout) or ""
        alive, _ = is_jwt_alive(jwt_tok, safety_margin_seconds=60)
        if not alive:
            return None
        return {
            "sessionid": sid,
            "sessionid_sign": sid_sign,
            "jwt_token": jwt_tok,
        }
    except Exception as exc:
        print(f"[JWTManager] HTTP signin error for {email}: {exc}", flush=True)
        return None


def _load_env_sessions_pool() -> list[dict[str, str]]:
    """Parse optional `TV_SESSIONS_JSON` and `TV_EMAILS_JSON` (`email` or `email:password`)."""
    raw_sessions = os.environ.get("TV_SESSIONS_JSON", "").strip()
    raw_emails = os.environ.get("TV_EMAILS_JSON", "").strip()
    pool: list[dict[str, str]] = [{} for _ in range(TOTAL_JWT_SLOTS)]

    if raw_sessions:
        try:
            parsed = json.loads(raw_sessions)
            if isinstance(parsed, list):
                for idx, entry in enumerate(parsed[:TOTAL_JWT_SLOTS]):
                    if isinstance(entry, dict):
                        pool[idx].update({k: str(v) for k, v in entry.items() if v is not None})
            elif isinstance(parsed, dict):
                for k, entry in parsed.items():
                    idx = int(k)
                    if 0 <= idx < TOTAL_JWT_SLOTS and isinstance(entry, dict):
                        pool[idx].update({ek: str(ev) for ek, ev in entry.items() if ev is not None})
        except Exception as exc:
            print(f"[JWTManager] Warning: failed to parse TV_SESSIONS_JSON: {exc}", flush=True)

    if raw_emails:
        try:
            parsed_e = json.loads(raw_emails)
            if isinstance(parsed_e, list):
                for idx, item in enumerate(parsed_e[:TOTAL_JWT_SLOTS]):
                    text = str(item or "").strip()
                    if not text:
                        continue
                    if ":" in text and "@" in text.split(":", 1)[0]:
                        em, pw = text.split(":", 1)
                        pool[idx].setdefault("email", em.strip())
                        pool[idx].setdefault("password", pw.strip())
                    else:
                        pool[idx].setdefault("email", text)
        except Exception as exc:
            print(f"[JWTManager] Warning: failed to parse TV_EMAILS_JSON: {exc}", flush=True)

    return pool


class JWTManager:
    """Per-slot JWT manager backed by `control/jwt/node_{0..20}.json.enc` in the HF Bucket."""

    def __init__(
        self,
        notebook_id: int,
        bucket: BucketClient | None = None,
        data_password: str | None = None,
    ) -> None:
        self.slot_id = int(notebook_id) % TOTAL_JWT_SLOTS
        self.notebook_id = self.slot_id
        self.bucket = bucket or BucketClient()
        password = data_password or os.environ.get("DATA_PASSWORD", "").strip()
        if not password:
            raise TVAuthError("DATA_PASSWORD is required to decrypt/encrypt JWT records.")
        self.fernet_key = derive_key(password)
        self._lock = threading.Lock()
        self._cached_record: dict[str, Any] | None = None
        self._env_pool = _load_env_sessions_pool()

    def _read_bucket_record(self, slot_idx: int) -> dict[str, Any] | None:
        remote_path = get_jwt_bucket_path(slot_idx)
        try:
            raw_enc = self.bucket.download_bytes(remote_path, must_exist=False)
            if raw_enc is None:
                return None
            return decrypt_json(raw_enc, self.fernet_key)
        except Exception as exc:
            print(f"[JWTManager] Could not read/decrypt {remote_path}: {exc}", flush=True)
            return None

    def _write_bucket_record(self, slot_idx: int, record: dict[str, Any]) -> None:
        remote_path = get_jwt_bucket_path(slot_idx)
        try:
            enc_bytes = encrypt_json(record, self.fernet_key)
            self.bucket.upload_bytes(remote_path, enc_bytes)
        except Exception as exc:
            print(f"[JWTManager] Warning: failed to persist JWT record to {remote_path}: {exc}", flush=True)

    @staticmethod
    def _build_record(
        slot_idx: int,
        jwt_token: str,
        payload: dict[str, Any],
        email: str = "",
        password: str = "",
        sessionid: str = "",
        sessionid_sign: str = "",
    ) -> dict[str, Any]:
        rec: dict[str, Any] = {
            "notebook_id": slot_idx,
            "email": email,
            "sessionid": sessionid,
            "sessionid_sign": sessionid_sign,
            "jwt_token": jwt_token,
            "user_id": int(payload.get("user_id", 0)),
            "exp": int(payload.get("exp", 0)),
            "iat": int(payload.get("iat", 0)),
            "plan": str(payload.get("plan", "")),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if password:
            rec["password"] = password
        return rec

    def get_jwt(self, force_refresh: bool = False) -> str:
        """Return an authenticated unexpired TradingView JWT (`user_id > 0`)."""
        with self._lock:
            if not force_refresh and self._cached_record:
                tok = self._cached_record.get("jwt_token", "")
                alive, _ = is_jwt_alive(tok)
                if alive:
                    return tok

            default_login_pw = os.environ.get("TV_LOGIN_PASSWORD", "").strip()
            for offset in range(TOTAL_JWT_SLOTS):
                candidate_idx = (self.slot_id + offset) % TOTAL_JWT_SLOTS
                bucket_rec = self._read_bucket_record(candidate_idx) or {}
                env_rec = self._env_pool[candidate_idx] if candidate_idx < len(self._env_pool) else {}

                email = bucket_rec.get("email") or env_rec.get("email") or ""
                acct_pw = bucket_rec.get("password") or env_rec.get("password") or default_login_pw
                sessionid = bucket_rec.get("sessionid") or env_rec.get("sessionid") or ""
                sessionid_sign = bucket_rec.get("sessionid_sign") or env_rec.get("sessionid_sign") or ""
                saved_jwt = bucket_rec.get("jwt_token") or env_rec.get("jwt_token") or ""

                # 1. Reuse saved unexpired JWT
                if not (force_refresh and offset == 0) and saved_jwt:
                    alive, payload = is_jwt_alive(saved_jwt)
                    if alive:
                        rec = self._build_record(
                            candidate_idx, saved_jwt, payload, email, acct_pw, sessionid, sessionid_sign
                        )
                        self._cached_record = rec
                        exp_rem_min = max(0, int((payload["exp"] - time.time()) / 60))
                        print(
                            f"[JWTManager] Reusing cached JWT from node_{candidate_idx} "
                            f"(user_id={payload['user_id']}, expires in {exp_rem_min}m).",
                            flush=True,
                        )
                        return saved_jwt

                # 2. Exchange saved sessionid cookie for a fresh JWT
                if sessionid:
                    fresh_jwt = extract_jwt_from_cookies(sessionid, sessionid_sign)
                    alive, payload = is_jwt_alive(fresh_jwt, safety_margin_seconds=60)
                    if alive and fresh_jwt:
                        rec = self._build_record(
                            candidate_idx, fresh_jwt, payload, email, acct_pw, sessionid, sessionid_sign
                        )
                        self._write_bucket_record(candidate_idx, rec)
                        self._cached_record = rec
                        print(
                            f"[JWTManager] Refreshed JWT via sessionid cookie for node_{candidate_idx} "
                            f"(user_id={payload['user_id']}) and saved to bucket.",
                            flush=True,
                        )
                        return fresh_jwt

                # 3. HTTP POST /accounts/signin/ fallback
                if email and acct_pw:
                    signin_res = http_signin_and_extract(email, acct_pw)
                    if signin_res:
                        fresh_jwt = signin_res["jwt_token"]
                        alive, payload = is_jwt_alive(fresh_jwt, safety_margin_seconds=60)
                        if alive:
                            rec = self._build_record(
                                candidate_idx,
                                fresh_jwt,
                                payload,
                                email=email,
                                password=acct_pw,
                                sessionid=signin_res.get("sessionid", ""),
                                sessionid_sign=signin_res.get("sessionid_sign", ""),
                            )
                            self._write_bucket_record(candidate_idx, rec)
                            self._cached_record = rec
                            print(
                                f"[JWTManager] Refreshed JWT via HTTP signin for node_{candidate_idx} "
                                f"(user_id={payload['user_id']}) and saved to bucket.",
                                flush=True,
                            )
                            return fresh_jwt

            raise TVAuthError(
                f"CRITICAL AUTH FAILURE: Slot {self.slot_id} exhausted all {TOTAL_JWT_SLOTS} "
                "TradingView accounts without obtaining an authenticated JWT (user_id > 0)."
            )


class TokenCoordinator:
    """Thread-safe JWT pause-and-refresh gate shared across all worker threads on a node."""

    def __init__(
        self,
        jwt_manager: Any,
        has_ultimate: bool = False,
        ultimate_jwt: str | None = None,
        ult_sessionid: str = "",
        ult_sessionid_sign: str = "",
        ultimate_refresh_fn: Callable[[], str | None] | None = None,
        safety_margin_seconds: int = JWT_EXPIRY_SAFETY_MARGIN_SECONDS,
        time_fn: Callable[[], float] = time.time,
    ) -> None:
        self.jwt_manager = jwt_manager
        self.has_ultimate = bool(has_ultimate)
        self._current_free_jwt: str = ""
        self._current_ult_jwt: str = (ultimate_jwt or "").strip()
        self.ult_sessionid = (ult_sessionid or "").strip()
        self.ult_sessionid_sign = (ult_sessionid_sign or "").strip()
        self.ultimate_refresh_fn = ultimate_refresh_fn
        self.safety_margin_seconds = int(safety_margin_seconds)
        self.time_fn = time_fn

        self._ready_event = threading.Event()
        self._ready_event.set()
        self._refresh_lock = threading.Lock()
        self._free_gen = 0
        self._ult_gen = 0

    @property
    def ready_event(self) -> threading.Event:
        return self._ready_event

    def _token_needs_refresh(self, tok: str, margin_seconds: int | None = None) -> bool:
        clean = (tok or "").strip()
        if not clean or clean == "unauthorized_user_token":
            return True
        margin = self.safety_margin_seconds if margin_seconds is None else int(margin_seconds)
        payload = decode_jwt_payload(clean)
        if payload:
            alive, _ = is_jwt_alive(clean, safety_margin_seconds=margin, now_ts=self.time_fn())
            return not alive
        if clean.startswith("eyJ"):
            return True
        return False

    def acquire_jwt(self, is_ultimate: bool = False, force_refresh: bool = False) -> str:
        self._ready_event.wait()

        use_ult = bool(is_ultimate and self.has_ultimate)
        cur_tok = self._current_ult_jwt if use_ult else self._current_free_jwt
        observed_gen = self._ult_gen if use_ult else self._free_gen

        if not force_refresh and not self._token_needs_refresh(cur_tok):
            return cur_tok

        with self._refresh_lock:
            cur_tok = self._current_ult_jwt if use_ult else self._current_free_jwt
            cur_gen = self._ult_gen if use_ult else self._free_gen

            if (cur_gen != observed_gen or not force_refresh) and not self._token_needs_refresh(cur_tok):
                return cur_tok

            self._ready_event.clear()
            try:
                if use_ult:
                    fresh_ult: str | None = None
                    if self.ultimate_refresh_fn is not None:
                        fresh_ult = self.ultimate_refresh_fn()
                    elif self.ult_sessionid:
                        fresh_ult = extract_jwt_from_cookies(self.ult_sessionid, self.ult_sessionid_sign)

                    clean_ult = (fresh_ult or "").strip()
                    if not clean_ult or clean_ult == "unauthorized_user_token" or self._token_needs_refresh(clean_ult, margin_seconds=60):
                        raise TVAuthError(
                            "CRITICAL AUTH FAILURE: Ultimate JWT is nearing expiration or rejected and cookie refresh failed."
                        )
                    self._current_ult_jwt = clean_ult
                    self._ult_gen += 1
                    return clean_ult

                if self.jwt_manager is None:
                    raise TVAuthError("CRITICAL AUTH FAILURE: JWTManager is required for Free worker pool.")

                need_force = bool(force_refresh or cur_tok)
                fresh_free = (self.jwt_manager.get_jwt(force_refresh=need_force) or "").strip()
                if not need_force and self._token_needs_refresh(fresh_free):
                    fresh_free = (self.jwt_manager.get_jwt(force_refresh=True) or "").strip()
                    need_force = True

                if not fresh_free or fresh_free == "unauthorized_user_token" or self._token_needs_refresh(fresh_free, margin_seconds=60):
                    raise TVAuthError("CRITICAL AUTH FAILURE: Failed to retrieve a valid unexpired Free JWT.")

                self._current_free_jwt = fresh_free
                self._free_gen += 1
                return fresh_free
            finally:
                self._ready_event.set()
