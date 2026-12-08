"""
TradingView WebSocket protocol framing, Fake-Spread Fallback detection, bulk Quote WS
probing, account tier probing, dynamic study metadata resolution, and corporate-action
attachment (`attach_events_to_df`).
"""

from __future__ import annotations

import base64
import json
import queue
import random
import re
import ssl
import string
import threading
import time
from typing import Any, Sequence

import numpy as np
import pandas as pd
import requests
import websocket


def generate_session_id(prefix: str = "cs") -> str:
    rand_part = "".join(random.choices(string.ascii_lowercase + string.digits, k=12))
    return f"{prefix}_{rand_part}"


def create_ws_message(func: str, param_list: list[Any]) -> str:
    payload = json.dumps({"m": func, "p": param_list}, separators=(",", ":"))
    return f"~m~{len(payload)}~m~{payload}"


def parse_ws_messages(buffer: str) -> tuple[list[str], str]:
    """
    Stream-parse complete `~m~<len>~m~<payload>` frames from `buffer`, measuring
    `<len>` in JavaScript UTF-16 code units (`+2` for astral characters `> U+FFFF`).
    """
    messages: list[str] = []
    idx = 0
    n = len(buffer)
    while idx < n:
        if not buffer.startswith("~m~", idx):
            next_marker = buffer.find("~m~", idx)
            if next_marker == -1:
                return messages, ""
            idx = next_marker
        end_len_idx = buffer.find("~m~", idx + 3)
        if end_len_idx == -1:
            break
        len_str = buffer[idx + 3 : end_len_idx]
        try:
            target_u16_len = int(len_str)
        except ValueError:
            idx = end_len_idx + 3
            continue
        start_msg = end_len_idx + 3
        if target_u16_len == 0:
            messages.append("")
            idx = start_msg
            continue

        pos = start_msg
        u16_acc = 0
        while pos < n and u16_acc < target_u16_len:
            rem = target_u16_len - u16_acc
            step_end = min(n, pos + rem)
            chunk = buffer[pos:step_end]
            if not chunk:
                break
            if ord(max(chunk)) <= 0xFFFF:
                u16_acc += len(chunk)
                pos = step_end
            else:
                for ch in chunk:
                    u16_acc += 2 if ord(ch) > 0xFFFF else 1
                    pos += 1
                    if u16_acc >= target_u16_len:
                        break

        if u16_acc < target_u16_len:
            break
        messages.append(buffer[start_msg:pos])
        idx = pos
    return messages, buffer[idx:]


def is_fake_spread_fallback(meta: dict[str, Any] | None) -> bool:
    """
    Detect TradingView's silent Fake-Spread parser fallback on delisted `/` or `-`
    tickers (e.g. `NYSE:NLY/PI` resolving as `BATS:NLY / BATS:PI` with `type == "spread"`
    and `len(legs) == 2`). Active `/` and `-` securities (`NYSE:NLY/PF`, `MYX:HIBISCS-C1B`)
    always resolve with `type != "spread"` and `<= 1` leg.
    """
    if not isinstance(meta, dict):
        return False
    sym_type = str(meta.get("type", "") or "").strip().lower()
    if sym_type == "spread":
        return True
    legs = meta.get("legs")
    if isinstance(legs, list) and len(legs) > 1:
        return True
    return False


def is_foreign_session_error(
    params: Sequence[Any],
    active_chart_session: str,
    active_quote_session: str | None = None,
) -> bool:
    """
    Return True if an `error` or `critical_error` WS frame explicitly names a `cs_*`,
    `qs_*`, or `rs_*` session ID that does NOT match the currently active session
    (i.e. a delayed teardown frame from the previous task on a reused WebSocket).
    """
    if not params:
        return False
    first = str(params[0] or "").strip()
    if first.startswith(("cs_", "qs_", "rs_")):
        valid_ids = {active_chart_session}
        if active_quote_session:
            valid_ids.add(active_quote_session)
        return first not in valid_ids
    return False


def bulk_probe_quotes_ws(
    symbols: Sequence[str],
    jwt_token: str,
    ws_url: str = "wss://data.tradingview.com/socket.io/websocket?from=chart%2F&type=chart",
    num_sockets: int = 8,
    batch_size: int = 300,
    batch_timeout_sec: float = 8.0,
) -> dict[str, dict[str, Any]]:
    """
    High-throughput parallel WebSocket `quote_add_symbols` verifier for `Phase 0: tdv-discovery`.
    Returns `{full_symbol: {"s": "ok" | "error", "v": {...}}}`.
    """
    unique_syms = list(dict.fromkeys(s.strip() for s in symbols if s and s.strip()))
    if not unique_syms:
        return {}

    batches: queue.Queue[list[str]] = queue.Queue()
    for i in range(0, len(unique_syms), batch_size):
        batches.put(unique_syms[i : i + batch_size])

    out: dict[str, dict[str, Any]] = {}
    out_lock = threading.Lock()

    def _quote_worker() -> None:
        ws = None
        buf = ""
        try:
            while True:
                try:
                    batch = batches.get_nowait()
                except queue.Empty:
                    break

                try:
                    if ws is None:
                        ws = websocket.create_connection(
                            ws_url,
                            header=[
                                "Origin: https://www.tradingview.com",
                                "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                            ],
                            sslopt={"cert_reqs": ssl.CERT_NONE},
                            timeout=15,
                        )
                        ws.recv()
                        ws.send(create_ws_message("set_auth_token", [jwt_token]))
                        buf = ""

                    qs = generate_session_id("qs_disc")
                    ws.send(create_ws_message("quote_create_session", [qs]))
                    ws.send(
                        create_ws_message(
                            "quote_set_fields",
                            [qs, "lp", "ch", "volume", "short_name", "type", "typespecs", "alternative"],
                        )
                    )
                    ws.send(create_ws_message("quote_add_symbols", [qs, *batch]))

                    pending = set(batch)
                    local_res: dict[str, dict[str, Any]] = {}
                    deadline = time.time() + batch_timeout_sec

                    while pending and time.time() < deadline:
                        try:
                            ws.settimeout(1.5)
                            raw = ws.recv()
                        except websocket.WebSocketTimeoutException:
                            if local_res:
                                # Break early if server already finished streaming available responses
                                break
                            continue
                        if not raw:
                            raise ConnectionError("Quote WS closed")

                        buf += raw
                        frames, buf = parse_ws_messages(buf)
                        for msg in frames:
                            if msg.startswith("~h~"):
                                ws.send(f"~m~{len(msg)}~m~{msg}")
                                continue
                            if not msg.startswith("{"):
                                continue
                            try:
                                obj = json.loads(msg)
                            except Exception:
                                continue
                            m_type = obj.get("m")
                            p = obj.get("p", [])
                            if m_type == "qsd" and len(p) >= 2 and p[0] == qs and isinstance(p[1], dict):
                                sym_name = str(p[1].get("n", ""))
                                s_code = str(p[1].get("s", "ok"))
                                v_val = p[1].get("v") or {}
                                prev = local_res.get(sym_name)
                                if prev is None:
                                    local_res[sym_name] = {"s": s_code, "v": dict(v_val) if isinstance(v_val, dict) else {}}
                                else:
                                    if s_code == "error":
                                        prev["s"] = "error"
                                    if isinstance(v_val, dict):
                                        prev["v"].update(v_val)
                            elif m_type == "quote_completed" and len(p) >= 2 and p[0] == qs:
                                pending.discard(str(p[1]))

                    try:
                        ws.send(create_ws_message("quote_delete_session", [qs]))
                    except Exception:
                        pass

                    with out_lock:
                        out.update(local_res)
                except Exception:
                    if ws is not None:
                        try:
                            ws.close()
                        except Exception:
                            pass
                        ws = None
                        buf = ""
                finally:
                    batches.task_done()
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass

    worker_cnt = max(1, min(num_sockets, batches.qsize()))
    threads = [threading.Thread(target=_quote_worker, daemon=True) for _ in range(worker_cnt)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return out


def verify_cookie_tier(
    sessionid: str,
    sessionid_sign: str = "",
) -> tuple[bool, str | None, str]:
    if not sessionid:
        return False, None, "Free"
    cookie_str = f"sessionid={sessionid}"
    if sessionid_sign:
        cookie_str += f"; sessionid_sign={sessionid_sign}"
    headers = {
        "Cookie": cookie_str,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }
    try:
        resp = requests.get("https://www.tradingview.com/", headers=headers, timeout=15)
        if resp.status_code != 200:
            return False, None, "Free"
        jwt_match = re.search(r'"auth_token"\s*:\s*"([^"]+)"', resp.text)
        jwt_token = jwt_match.group(1) if jwt_match else None
        if not jwt_token or jwt_token == "unauthorized_user_token":
            return False, None, "Free"

        jwt_plan = ""
        try:
            parts = jwt_token.split(".")
            if len(parts) == 3:
                pad = "=" * ((4 - len(parts[1]) % 4) % 4)
                payload = json.loads(base64.urlsafe_b64decode((parts[1] + pad).encode("ascii")).decode("utf-8"))
                jwt_plan = str(payload.get("plan", "")).strip().lower()
        except Exception:
            pass

        pro_plan_match = re.search(r'"pro_plan"\s*:\s*"([^"]*)"', resp.text)
        pro_plan_val = pro_plan_match.group(1).strip().lower() if pro_plan_match else ""

        is_pro = bool(
            re.search(r'"is_pro"\s*:\s*true', resp.text)
            or "prodata.tradingview.com" in resp.text
            or (pro_plan_val and pro_plan_val not in ("free", "none", "null"))
            or (jwt_plan and jwt_plan not in ("free", "none", "null"))
        )
        return True, jwt_token, ("Ultimate" if is_pro else "Free")
    except Exception:
        return False, None, "Free"


DEFAULT_STUDY_SCRIPTS: dict[str, str] = {
    "splits": "Splits@tv-basicstudies-281",
    "dividends": "Dividends@tv-basicstudies-281",
    "earnings": "Earnings@tv-basicstudies-281",
    "rolls": "BarSetContinuousRollDates@tv-corestudies-50",
}


def resolve_live_study_descriptors(jwt_token: str, max_attempts: int = 3) -> dict[str, str]:
    auth_tok = (jwt_token or "").strip()
    if not auth_tok or auth_tok == "unauthorized_user_token":
        raise ValueError("resolve_live_study_descriptors requires a valid authenticated JWT.")

    scripts = dict(DEFAULT_STUDY_SCRIPTS)
    targets: dict[str, str] = {
        "Splits@tv-basicstudies-": "splits",
        "Dividends@tv-basicstudies-": "dividends",
        "Earnings@tv-basicstudies-": "earnings",
        "BarSetContinuousRollDates@tv-corestudies-": "rolls",
    }

    for attempt in range(1, max_attempts + 1):
        ws = None
        try:
            ws = websocket.create_connection(
                "wss://data.tradingview.com/socket.io/websocket?from=chart%2F&type=chart",
                header=[
                    "Origin: https://www.tradingview.com",
                    "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                ],
                sslopt={"cert_reqs": ssl.CERT_NONE},
                timeout=15,
            )
            ws.recv()
            ws.send(create_ws_message("set_auth_token", [auth_tok]))
            ws.send(create_ws_message("request_studies_metadata", ["st_meta_req"]))

            best_versions: dict[str, tuple[int, str]] = {}
            ws_buf = ""
            start = time.time()
            done = False

            while time.time() - start < 10.0 and not done:
                ws.settimeout(6.0)
                raw = ws.recv()
                if not raw:
                    break
                ws_buf += raw
                frames, ws_buf = parse_ws_messages(ws_buf)
                for part in frames:
                    if not part:
                        continue
                    if part.startswith("~h~"):
                        ws.send(f"~m~{len(part)}~m~{part}")
                        continue
                    if not part.startswith("{"):
                        continue
                    try:
                        data = json.loads(part)
                    except Exception:
                        continue
                    if data.get("m") == "studies_metadata":
                        params = data.get("p", [])
                        meta = params[1] if len(params) > 1 else params[0]
                        for item in meta.get("metainfo", []):
                            sid = item.get("id", "").rstrip("!")
                            if "PriceSupport" in sid:
                                continue
                            for prefix, key_name in targets.items():
                                if sid.startswith(prefix):
                                    ver_str = sid.replace(prefix, "")
                                    try:
                                        ver = int(ver_str)
                                    except ValueError:
                                        ver = 0
                                    if key_name not in best_versions or ver >= best_versions[key_name][0]:
                                        best_versions[key_name] = (ver, sid)
                        done = True
                        break

            if best_versions:
                for key_name, (_, sid) in best_versions.items():
                    scripts[key_name] = sid
                print(f"[Protocol] Dynamically resolved study versions: {scripts}", flush=True)
                return scripts
        except Exception as exc:
            if attempt == max_attempts:
                print(
                    f"[Protocol] Dynamic study metadata lookup fallback to defaults after {max_attempts} attempts ({exc})",
                    flush=True,
                )
            else:
                time.sleep(1.0 * attempt)
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass
    return scripts


def _sanitize_event_tuple(values: Sequence[Any]) -> tuple[Any, ...]:
    cleaned: list[Any] = []
    for item in values:
        if isinstance(item, (float, np.floating)):
            fval = float(item)
            if np.isnan(fval) or np.isinf(fval) or abs(fval) >= 1e90:
                cleaned.append(None)
            else:
                cleaned.append(fval)
        elif isinstance(item, (int, np.integer)) and not isinstance(item, bool):
            ival = int(item)
            if abs(ival) >= 10**90:
                cleaned.append(None)
            else:
                cleaned.append(ival)
        else:
            cleaned.append(item)
    return tuple(cleaned)


def attach_events_to_df(
    df: pd.DataFrame,
    raw_events: dict[str, Any] | None,
    interval: str = "1D",
) -> pd.DataFrame:
    if df.empty:
        return df

    if "raw_split" not in df.columns:
        df["raw_split"] = np.nan
    if "raw_dividend" not in df.columns:
        df["raw_dividend"] = None
    if "raw_earnings" not in df.columns:
        df["raw_earnings"] = None
    if "raw_roll" not in df.columns:
        df["raw_roll"] = None

    if not raw_events:
        return df

    times = df["time"].values
    n_times = len(times)
    if n_times == 0:
        return df

    max_delta = 8 * 86400 if interval == "1W" else (35 * 86400 if interval == "1M" else 86400)

    def find_target_idx(event_ts_sec: float) -> int | None:
        if interval in ("1D", "1", "5", "15", "60", "240"):
            start_of_day = (int(event_ts_sec) // 86400) * 86400
            end_of_day = start_of_day + 86400
            idx = int(np.searchsorted(times, start_of_day))
            if idx < n_times and times[idx] < end_of_day:
                return idx
            return None
        else:
            cand_idx = int(np.searchsorted(times, event_ts_sec, side="right")) - 1
            if 0 <= cand_idx < n_times and (event_ts_sec - times[cand_idx]) <= max_delta:
                return cand_idx
            return None

    for sp in raw_events.get("splits", []):
        if isinstance(sp, (list, tuple)) and len(sp) >= 2:
            try:
                sp_ts, sp_factor = float(sp[0]), float(sp[1])
                idx = find_target_idx(sp_ts)
                if idx is not None:
                    df.iat[idx, df.columns.get_loc("raw_split")] = sp_factor
            except Exception:
                pass

    for sp_st in raw_events.get("splits_study", []):
        v = sp_st.get("v", []) if isinstance(sp_st, dict) else []
        if len(v) >= 3 and v[2]:
            try:
                study_factor = float(v[1]) / float(v[2])
                target_ts = (float(v[3]) / 1000.0) if (len(v) >= 4 and v[3]) else float(v[0])
                idx = find_target_idx(target_ts)
                if idx is None and v[0]:
                    idx = find_target_idx(float(v[0]))
                if idx is not None and pd.isna(df.iat[idx, df.columns.get_loc("raw_split")]):
                    df.iat[idx, df.columns.get_loc("raw_split")] = study_factor
            except Exception:
                pass

    for d in raw_events.get("dividends", []):
        v = d.get("v", []) if isinstance(d, dict) else []
        if len(v) >= 3 and v[2]:
            try:
                ex_ts = float(v[2]) / 1000.0
                idx = find_target_idx(ex_ts)
                if idx is None and v[0] and float(v[0]) > 100000:
                    idx = find_target_idx(float(v[0]))
                if idx is not None:
                    df.iat[idx, df.columns.get_loc("raw_dividend")] = _sanitize_event_tuple(v)
            except Exception:
                pass

    for e in raw_events.get("earnings", []):
        v = e.get("v", []) if isinstance(e, dict) else []
        if len(v) >= 5 and v[4]:
            try:
                ann_ts = float(v[4]) / 1000.0
                idx = find_target_idx(ann_ts)
                if idx is None and v[0] and float(v[0]) > 100000:
                    idx = find_target_idx(float(v[0]))
                if idx is not None:
                    df.iat[idx, df.columns.get_loc("raw_earnings")] = _sanitize_event_tuple(v)
            except Exception:
                pass

    for r in raw_events.get("rolls", []):
        v = r.get("v", []) if isinstance(r, dict) else []
        if len(v) >= 4 and v[0] is not None:
            try:
                roll_ts = float(v[0])
                idx = find_target_idx(roll_ts)
                if idx is not None:
                    df.iat[idx, df.columns.get_loc("raw_roll")] = _sanitize_event_tuple(v[:4])
            except Exception:
                pass

    return df
