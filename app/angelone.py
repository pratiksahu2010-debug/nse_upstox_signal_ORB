"""Angel One SmartAPI market-data client.

This client intentionally exposes only read-only market-data operations.  It
does not implement order placement, modification, cancellation, or positions.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import os
import socket
import struct
import threading
import time
import uuid
from collections import deque
from datetime import date, datetime, time as clock_time, timedelta
from typing import Optional

import numpy as np
import pandas as pd
import requests

from .config import IST

log = logging.getLogger("angelone")
API_BASE = os.getenv("ANGEL_API_BASE", "https://apiconnect.angelone.in").rstrip("/")
# The SmartAPI User documentation identifies this as the instrument-master URL.
MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
CANDLE_PATH = "/rest/secure/angelbroking/historical/v1/getCandleData"
QUOTE_PATH = "/rest/secure/angelbroking/market/v1/quote/"
AUTH_PATH = "/rest/auth/angelbroking/user/v1/loginByPassword"
TOKEN_PATH = "/rest/auth/angelbroking/jwt/v1/generateTokens"
AUTH_ERRORS = {"AG8001", "AG8002", "AG8003", "AB8050", "AB8051", "AB1010", "AB1011", "AB1050"}
OHLCV = ["open", "high", "low", "close", "volume"]


class AngelOneError(RuntimeError):
    pass


class AngelOneRateLimited(AngelOneError):
    def __init__(self, retry_after: float):
        self.retry_after = max(0.0, float(retry_after))
        super().__init__(f"Angel One rate-limit circuit open; retry after {self.retry_after:.1f}s")


class SlidingWindowBudget:
    """Account-wide sliding-window request budget with a fail-fast cooldown."""
    def __init__(self, per_second: int, per_minute: int, per_hour: int):
        self.caps = ((1.0, int(per_second)), (60.0, int(per_minute)),
                     (3600.0, int(per_hour)))
        self.hits = deque()
        self.lock = threading.Lock()
        self.cooldown_until = 0.0
        self.total = 0
        self.wait_seconds = 0.0
        self.wait_count = 0

    def defer(self, seconds: float):
        with self.lock:
            self.cooldown_until = max(self.cooldown_until,
                                      time.monotonic() + max(1.0, float(seconds)))

    def is_deferred(self) -> bool:
        with self.lock:
            return time.monotonic() < self.cooldown_until

    def acquire(self):
        started = time.monotonic()
        while True:
            with self.lock:
                now = time.monotonic()
                while self.hits and now - self.hits[0] > 3600.0:
                    self.hits.popleft()
                if now < self.cooldown_until:
                    raise AngelOneRateLimited(self.cooldown_until - now)
                wait = 0.0
                for window, cap in self.caps:
                    recent = [stamp for stamp in self.hits if now - stamp <= window]
                    if len(recent) >= cap:
                        wait = max(wait, window - (now - recent[0]) + 0.02)
                if wait <= 0:
                    self.hits.append(now)
                    self.total += 1
                    elapsed = now - started
                    self.wait_seconds += elapsed
                    if elapsed >= 0.01:
                        self.wait_count += 1
                    return
            time.sleep(min(wait, 2.0))

    def usage(self):
        now = time.monotonic()
        with self.lock:
            return {
                "requests_last_minute": sum(now - stamp <= 60 for stamp in self.hits),
                "requests_last_hour": sum(now - stamp <= 3600 for stamp in self.hits),
                "total_requests": self.total,
                "wait_seconds": round(self.wait_seconds, 2),
                "wait_count": self.wait_count,
                "rate_limited": now < self.cooldown_until,
                "retry_after_seconds": round(max(0.0, self.cooldown_until - now), 2),
            }


EXCHANGE_ALIASES = {
    "NSE_CM": "NSE", "NSE_FO": "NFO",
    "BSE_CM": "BSE", "BSE_FO": "BFO",
    "MCX_FO": "MCX", "NCDEX": "NCDEX",
}


def normalize_exchange(exchange: str) -> str:
    value = str(exchange or "").upper().strip()
    return EXCHANGE_ALIASES.get(value, value)


def instrument_key(exchange: str, token: str) -> str:
    exchange = normalize_exchange(exchange)
    token = str(token or "").strip()
    if not exchange or not token:
        return ""
    return f"ANGEL:{exchange}:{token}"


def parse_instrument_key(key: str):
    parts = str(key or "").split(":", 2)
    if len(parts) != 3 or parts[0] != "ANGEL" or not parts[1] or not parts[2]:
        return None, None
    return normalize_exchange(parts[1]), parts[2]


def _totp(secret: str, at: Optional[float] = None, digits: int = 6, period: int = 30) -> str:
    """RFC 6238 TOTP using only the Python standard library."""
    key = base64.b32decode(secret.strip().replace(" ", "").upper() + "=" * ((8 - len(secret.strip().replace(" ", "")) % 8) % 8))
    counter = int((time.time() if at is None else at) // period)
    digest = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    number = struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF
    return str(number % (10 ** digits)).zfill(digits)


def _jwt_expiry(token: str) -> Optional[int]:
    try:
        payload = token.split(".")[1]
        payload += "=" * ((4 - len(payload) % 4) % 4)
        data = json.loads(base64.urlsafe_b64decode(payload.encode("ascii")))
        return int(data.get("exp")) if data.get("exp") else None
    except Exception:
        return None


def _epoch_ms(value):
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        number = int(value)
        return number if number > 10**11 else number * 1000
    text = str(value).strip()
    try:
        stamp = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        stamp = None
        for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M"):
            try:
                stamp = datetime.strptime(text, fmt).replace(tzinfo=IST)
                break
            except ValueError:
                pass
    if stamp is None:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=IST)
    return int(stamp.timestamp() * 1000)


def _price(value):
    try:
        number = float(value)
        return number / 100.0 if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


class AngelOneClient:
    """SmartAPI REST + auth adapter compatible with the existing scanner interface."""
    def __init__(self):
        self.api_key = os.getenv("ANGEL_API_KEY", "").strip()
        self.client_code = os.getenv("ANGEL_CLIENT_CODE", "").strip()
        self.pin = os.getenv("ANGEL_PIN", "").strip()
        self.totp_secret = os.getenv("ANGEL_TOTP_SECRET", "").strip()
        self.credentials_configured = bool(
            self.api_key and self.client_code and self.pin and self.totp_secret
        )
        self.auth_failed = False
        self.auth_status = None
        self.auth_retry_after = 0.0
        self.last_success_at = None
        self.last_error = ""
        self.last_status = None
        self.request_count = 0
        self.failure_count = 0
        self.status_counts = {}
        self._jwt = ""
        self._refresh_token = ""
        self._feed_token = ""
        self._auth_expiry = 0
        self._auth_lock = threading.RLock()
        self._local = threading.local()
        self._state_lock = threading.Lock()
        self._instrument_meta = {}
        self.market_stream = None
        # Use the lower limits in the currently published SmartAPI rate table.
        # Historical candles are fetched pre-market; live 5m bars come from WS.
        self.budget = SlidingWindowBudget(2, 40, 2000)
        # Live Market Data docs describe 50 tokens/request and 1 request/second.
        self.quote_budget = SlidingWindowBudget(1, 500, 5000)
        self._quote_disabled = False
        self._allow_market_history = os.getenv(
            "ANGEL_ALLOW_HISTORICAL_MARKET_CALLS", "0"
        ).strip().lower() in {"1", "true", "yes", "on"}
        self._client_local_ip = os.getenv("ANGEL_CLIENT_LOCAL_IP", "") or self._local_ip()
        self._client_public_ip = os.getenv("ANGEL_CLIENT_PUBLIC_IP", "").strip()
        self._client_mac = os.getenv("ANGEL_CLIENT_MAC", "") or self._mac_address()

    @staticmethod
    def _local_ip():
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"

    @staticmethod
    def _mac_address():
        value = uuid.getnode()
        return ":".join(f"{(value >> shift) & 0xff:02x}" for shift in range(40, -1, -8))

    @staticmethod
    def _discover_public_ip():
        # SmartAPI requires a client-public-IP header. Render free instances do
        # not have a static egress IP; allow an explicit override and otherwise
        # discover the current egress address without disabling TLS verification.
        try:
            response = requests.get("https://api.ipify.org", timeout=(2, 3), verify=True)
            response.raise_for_status()
            value = response.text.strip()
            import ipaddress
            ipaddress.ip_address(value)
            return value
        except Exception:
            log.warning("Could not discover Render public egress IP; set ANGEL_CLIENT_PUBLIC_IP if SmartAPI rejects login")
            return "127.0.0.1"

    @property
    def _token(self):
        # Compatibility for the existing engine's provider-readiness checks.
        return self._jwt

    def _session(self):
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"Accept": "application/json"})
            self._local.session = session
        return session

    def _headers(self, auth=True):
        if not self._client_public_ip:
            self._client_public_ip = self._discover_public_ip()
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "X-PrivateKey": self.api_key,
            "X-UserType": "USER",
            "X-SourceID": "WEB",
            "X-ClientLocalIP": self._client_local_ip or "127.0.0.1",
            "X-ClientPublicIP": self._client_public_ip or "127.0.0.1",
            "X-MACAddress": self._client_mac,
        }
        if auth and self._jwt:
            headers["Authorization"] = (
                self._jwt if self._jwt.startswith("Bearer ")
                else f"Bearer {self._jwt}"
            )
        return headers

    def _post(self, path: str, payload: dict, *, auth=True, budget=None):
        if budget is not None:
            budget.acquire()
        response = self._session().post(
            API_BASE + path, json=payload, headers=self._headers(auth=auth),
            timeout=(5, 15), verify=True,
        )
        with self._state_lock:
            self.request_count += 1
            self.last_status = response.status_code
            self.status_counts[response.status_code] = self.status_counts.get(response.status_code, 0) + 1
        try:
            body = response.json()
        except ValueError:
            body = {}
        if response.status_code == 403:
            message = str(body.get("message") or response.text or "HTTP 403")
            code = str(body.get("errorcode") or body.get("errorCode") or "")
            # Never hammer a 403 endpoint: even a permission-style 403 is
            # isolated behind a one-minute circuit, not retried per symbol.
            if budget is not None:
                budget.defer(60)
            else:
                self.auth_failed = True
                self.auth_status = 403
                self.auth_retry_after = time.monotonic() + 60.0
            if "rate" in message.lower() or code == "AB1021":
                raise AngelOneRateLimited(60)
            self.last_error = f"HTTP 403: {message[:180]}"
            with self._state_lock:
                self.failure_count += 1
            raise AngelOneError(f"Angel One HTTP 403: {message[:180]}")
        if response.status_code in (401,):
            self.auth_failed = True
            self.auth_status = response.status_code
            self.auth_retry_after = time.monotonic() + 60.0
            self.last_error = "HTTP 401 authentication rejected"
            with self._state_lock:
                self.failure_count += 1
            raise AngelOneError("Angel One authentication rejected (HTTP 401)")
        if response.status_code == 429:
            if budget is not None:
                budget.defer(60)
            self.last_error = "HTTP 429 rate limit"
            raise AngelOneRateLimited(60)
        if response.status_code >= 500:
            with self._state_lock:
                self.failure_count += 1
            self.last_error = f"HTTP {response.status_code} server error"
            raise AngelOneError(f"Angel One server error HTTP {response.status_code}")
        if not response.ok:
            raise AngelOneError(f"Angel One HTTP {response.status_code}: {str(body)[:180]}")
        if isinstance(body, dict) and body.get("status") is False:
            code = str(body.get("errorcode") or body.get("errorCode") or "")
            message = str(body.get("message") or "SmartAPI request failed")
            if code in AUTH_ERRORS:
                self.auth_failed = True
                self.auth_status = code
                self.auth_retry_after = time.monotonic() + 60.0
                self.last_error = f"authentication rejected ({code})"
                raise AngelOneError(f"Angel One authentication rejected ({code})")
            if code == "AB1021" or "exceeding access rate" in message.lower():
                if budget is not None:
                    budget.defer(60)
                raise AngelOneRateLimited(60)
            raise AngelOneError(f"Angel One {code or 'API error'}: {message[:180]}")
        self.last_success_at = datetime.now(IST).isoformat(timespec="seconds")
        self.last_error = ""
        self.auth_failed = False
        self.auth_status = None
        self.auth_retry_after = 0.0
        return body

    def ensure_session(self, force=False):
        if not self.credentials_configured:
            raise AngelOneError(
                "Angel One credentials missing; configure ANGEL_API_KEY, "
                "ANGEL_CLIENT_CODE, ANGEL_PIN and ANGEL_TOTP_SECRET"
            )
        with self._auth_lock:
            now = int(time.time())
            if (not force and self.auth_failed
                    and time.monotonic() < self.auth_retry_after):
                raise AngelOneError("Angel One authentication retry cooldown is active")
            if not force and self._jwt and self._auth_expiry > now + 120:
                return True
            if self._refresh_token and not force:
                try:
                    self._generate_tokens()
                    if self._jwt:
                        return True
                except Exception as exc:
                    log.warning("Angel One refresh-token renewal failed; trying TOTP login: %s",
                                type(exc).__name__)
            if self._refresh_token and force:
                try:
                    self._generate_tokens()
                    if self._jwt:
                        return True
                except Exception:
                    pass
            self._login()
            return True

    def _login(self):
        payload = {
            "clientcode": self.client_code,
            "password": self.pin,
            "totp": _totp(self.totp_secret),
        }
        response = self._post(AUTH_PATH, payload, auth=False)
        data = response.get("data") or {}
        self._install_tokens(data)

    def _generate_tokens(self):
        if not self._refresh_token:
            raise AngelOneError("Angel One refresh token unavailable")
        response = self._post(TOKEN_PATH, {"refreshToken": self._refresh_token},
                              auth=True)
        self._install_tokens(response.get("data") or {})

    def _install_tokens(self, data):
        jwt = str(data.get("jwtToken") or "").strip()
        refresh = str(data.get("refreshToken") or "").strip()
        feed = str(data.get("feedToken") or "").strip()
        if not jwt or not feed:
            raise AngelOneError("Angel One authentication response missing JWT/feed token")
        self._jwt = jwt.removeprefix("Bearer ").strip()
        self._refresh_token = refresh
        self._feed_token = feed
        expiry = _jwt_expiry(self._jwt)
        # SmartAPI sessions are documented to remain active until midnight.
        self._auth_expiry = expiry or int(
            datetime.now(IST).replace(hour=23, minute=55, second=0, microsecond=0).timestamp()
        )
        self.auth_failed = False
        self.auth_status = None
        self.auth_retry_after = 0.0
        self.last_error = ""

    def websocket_headers(self):
        self.ensure_session()
        return {
            # SmartAPI WebSocket V2 expects the raw jwtToken; REST uses Bearer.
            "Authorization": self._jwt,
            "x-api-key": self.api_key,
            "x-client-code": self.client_code,
            "x-feed-token": self._feed_token,
        }

    def refresh_auth(self):
        with self._auth_lock:
            self.ensure_session(force=True)
        return True

    def set_instruments(self, instrument_meta: dict):
        self._instrument_meta = dict(instrument_meta or {})

    def instrument_meta(self, key: str):
        return self._instrument_meta.get(key)

    def mode_for_key(self, key: str) -> int:
        meta = self.instrument_meta(key) or {}
        kind = str(meta.get("instrumenttype") or "").upper()
        return 3 if kind.startswith("OPT") else 2

    def historical_blocked(self, now=None) -> bool:
        now = now or datetime.now(IST)
        return bool(
            clock_time(9, 15) <= now.time() < clock_time(15, 30)
            and not self._allow_market_history
        )

    def historical(self, key: str, from_date, to_date, interval: int = 5) -> pd.DataFrame:
        exchange, token = parse_instrument_key(key)
        if not exchange or not token:
            raise AngelOneError(f"invalid Angel One instrument key: {key}")
        now = datetime.now(IST)
        if self.historical_blocked(now):
            raise AngelOneError(
                "historical_candle_market_hours_blocked; use the live WebSocket cache"
            )
        self.ensure_session()
        interval_map = {1: "ONE_MINUTE", 3: "THREE_MINUTE", 5: "FIVE_MINUTE",
                        10: "TEN_MINUTE", 15: "FIFTEEN_MINUTE",
                        30: "THIRTY_MINUTE", 60: "ONE_HOUR"}
        interval_name = interval_map.get(int(interval))
        if not interval_name:
            raise ValueError(f"unsupported Angel One candle interval: {interval}")
        start = datetime.combine(from_date, clock_time(9, 15))
        end = datetime.combine(to_date, clock_time(15, 30))
        payload = {
            "exchange": exchange,
            "symboltoken": token,
            "interval": interval_name,
            "fromdate": start.strftime("%Y-%m-%d %H:%M"),
            "todate": end.strftime("%Y-%m-%d %H:%M"),
        }
        response = self._post(CANDLE_PATH, payload, budget=self.budget)
        candles = response.get("data") or []
        if not candles:
            return pd.DataFrame(columns=OHLCV)
        rows = []
        for item in candles:
            if not isinstance(item, (list, tuple)) or len(item) < 6:
                continue
            rows.append((item[0], item[1], item[2], item[3], item[4], item[5]))
        if not rows:
            return pd.DataFrame(columns=OHLCV)
        frame = pd.DataFrame(rows, columns=["timestamp"] + OHLCV)
        def local_timestamp(value):
            try:
                stamp = pd.Timestamp(value)
                return stamp.tz_localize(IST) if stamp.tzinfo is None else stamp.tz_convert(IST)
            except (TypeError, ValueError, OverflowError):
                return pd.NaT
        frame["timestamp"] = frame["timestamp"].map(local_timestamp)
        for column in OHLCV:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
        values = frame[OHLCV].to_numpy(dtype=float)
        valid = frame["timestamp"].notna().to_numpy() & np.isfinite(values).all(axis=1)
        valid &= frame["volume"].to_numpy(dtype=float) >= 0
        valid &= frame["high"].to_numpy(dtype=float) >= frame[["open", "close", "low"]].max(axis=1).to_numpy(dtype=float)
        valid &= frame["low"].to_numpy(dtype=float) <= frame[["open", "close", "high"]].min(axis=1).to_numpy(dtype=float)
        frame = frame.loc[valid].set_index("timestamp").sort_index()
        return frame[~frame.index.duplicated(keep="last")][OHLCV]

    def intraday(self, key: str, interval: int = 5) -> pd.DataFrame:
        if int(interval) != 5 or self.market_stream is None:
            return pd.DataFrame(columns=OHLCV)
        return self.market_stream.candles_frame(key)

    def full_quotes(self, keys: list[str]) -> dict:
        """Fallback REST FULL snapshots, in batches of 50; WS remains primary."""
        if self._quote_disabled or not keys:
            return {}
        self.ensure_session()
        grouped = {}
        for key in dict.fromkeys(keys):
            exchange, token = parse_instrument_key(key)
            if exchange and token:
                grouped.setdefault(exchange, []).append((key, token))
        out = {}
        for exchange, items in grouped.items():
            for start in range(0, len(items), 50):
                batch = items[start:start + 50]
                payload = {"mode": "FULL", "exchangeTokens": {
                    exchange: [token for _key, token in batch]
                }}
                try:
                    response = self._post(QUOTE_PATH, payload, budget=self.quote_budget)
                except AngelOneRateLimited:
                    raise
                except Exception as exc:
                    self._quote_disabled = True
                    self.last_error = str(exc)[:180]
                    log.warning("Angel One FULL quote fallback disabled after error: %s",
                                type(exc).__name__)
                    return out
                data = response.get("data") or {}
                for item in data.get("fetched") or []:
                    token = str(item.get("symbolToken") or "")
                    key = instrument_key(exchange, token)
                    depth = item.get("depth") or {}
                    buys = depth.get("buy") or []
                    sells = depth.get("sell") or []
                    bid = float(buys[0].get("price")) if buys and buys[0].get("price") is not None else None
                    ask = float(sells[0].get("price")) if sells and sells[0].get("price") is not None else None
                    quote_ts = _epoch_ms(item.get("exchFeedTime"))
                    last_price = float(item.get("ltp") or 0)
                    out[key] = {
                        "instrument_token": key,
                        "ltp": last_price,
                        "last_price": last_price,
                        "timestamp": quote_ts,
                        "volume": int(item.get("tradeVolume") or 0),
                        "oi": int(item.get("opnInterest") or 0),
                        "exchange_ts_ms": quote_ts,
                        "bid": bid, "ask": ask,
                        "bid_qty": int(buys[0].get("quantity") or 0) if buys else None,
                        "ask_qty": int(sells[0].get("quantity") or 0) if sells else None,
                        "depth": {"buy": buys, "sell": sells},
                    }
        return out

    def ltp(self, keys: list[str]) -> dict:
        quotes = self.full_quotes(keys)
        return {key: value.get("ltp") for key, value in quotes.items()
                if value.get("ltp") is not None}

    def option_contracts(self, underlying: str, expiry_date=None) -> list:
        wanted = str(underlying or "").upper()
        rows = []
        for key, meta in self._instrument_meta.items():
            if str(meta.get("name") or "").upper() != wanted:
                continue
            if not str(meta.get("instrumenttype") or "").upper().startswith("OPT"):
                continue
            if expiry_date and str(meta.get("expiry")) != str(expiry_date):
                continue
            rows.append(dict(meta, instrument_key=key))
        return rows

    def option_chain(self, underlying: str, expiry_date: str) -> list:
        return self.option_contracts(underlying, expiry_date)

    def diagnostics(self):
        return {
            "provider": "angelone",
            "credentials_configured": self.credentials_configured,
            "auth_failed": self.auth_failed,
            "auth_status": self.auth_status,
            "last_success_at": self.last_success_at,
            "last_error": self.last_error,
            "last_status": self.last_status,
            "request_count": self.request_count,
            "failure_count": self.failure_count,
            "status_counts": dict(self.status_counts),
            "historical_budget": self.budget.usage(),
            "quote_budget": self.quote_budget.usage(),
            "optional_data_disabled": ["full_quotes"] if self._quote_disabled else [],
        }


def iter_json_array(response, chunk_size=1 << 20):
    """Incrementally decode Angel One's large top-level JSON instrument array."""
    decoder = json.JSONDecoder()
    buffer = ""
    started = False
    for chunk in response.iter_content(chunk_size=chunk_size):
        if not chunk:
            continue
        buffer += chunk.decode("utf-8", errors="strict")
        while True:
            index = 0
            while index < len(buffer) and (buffer[index].isspace() or buffer[index] in "[,"):
                index += 1
            if index >= len(buffer):
                buffer = ""
                break
            if buffer[index] == "]":
                return
            try:
                obj, end = decoder.raw_decode(buffer, index)
            except json.JSONDecodeError:
                buffer = buffer[index:]
                break
            if isinstance(obj, dict):
                yield obj
            buffer = buffer[end:]
            started = True
    if buffer.strip() not in ("", "]") and not started:
        raise AngelOneError("Angel One instrument master was not valid JSON")


def stream_master():
    """Stream the official OpenAPIScripMaster JSON without loading it all at once."""
    with requests.get(MASTER_URL, stream=True, timeout=(10, 120), verify=True) as response:
        response.raise_for_status()
        yield from iter_json_array(response)
