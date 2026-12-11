"""Angel One SmartAPI WebSocket Streaming 2.0 client.

The implementation follows the documented binary protocol directly rather than
using smartapi-python's shared class-level subscription state or TLS overrides.
One socket is used for the whole bot; base underlyings use Quote mode and
selected option contracts use Snap Quote mode.
"""
import asyncio
import json
import logging
import math
import random
import struct
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

import pandas as pd
import websockets

from .config import IST
from .angelone import parse_instrument_key

log = logging.getLogger("angelone.websocket")
WS_URL = "wss://smartapisocket.angelone.in/smart-stream"
EXCHANGE_TYPES = {
    "NSE": 1, "NFO": 2, "BSE": 3, "BFO": 4, "MCX": 5, "NCX": 7, "CDS": 13,
}
SESSION_START = (9, 15)
SESSION_END = (15, 30)
SUBSCRIPTION_LIMIT = 1000
QUOTE_MODE = 2
SNAP_QUOTE_MODE = 3


def _iso_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _age_seconds(value):
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(str(value))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - stamp.astimezone(timezone.utc)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def parse_binary_packet(packet: bytes) -> dict:
    """Decode documented SmartAPI LTP (51), Quote (123), Snap Quote (379) packets."""
    if not isinstance(packet, (bytes, bytearray, memoryview)) or len(packet) < 51:
        raise ValueError("Angel One packet shorter than 51-byte LTP payload")
    packet = bytes(packet)
    mode = packet[0]
    exchange_type = packet[1]
    token = packet[2:27].split(b"\x00", 1)[0].decode("utf-8", errors="strict")
    if not token:
        raise ValueError("Angel One packet has empty token")
    sequence = struct.unpack_from("<q", packet, 27)[0]
    exchange_ts = struct.unpack_from("<q", packet, 35)[0]
    raw_ltp = struct.unpack_from("<q", packet, 43)[0]
    if mode not in (1, 2, 3):
        raise ValueError(f"unsupported Angel One subscription mode {mode}")
    if mode == 2 and len(packet) < 123:
        raise ValueError("Angel One Quote packet shorter than 123 bytes")
    if mode == 3 and len(packet) < 379:
        raise ValueError("Angel One Snap Quote packet shorter than 379 bytes")
    if mode == 1 and len(packet) != 51:
        raise ValueError("invalid Angel One LTP packet length")

    out = {
        "subscription_mode": mode,
        "exchange_type": exchange_type,
        "token": token,
        "sequence_number": sequence,
        "exchange_ts_ms": exchange_ts,
        "ltp": raw_ltp / 100.0,
        "volume": None,
        "oi": None,
        "bid": None,
        "ask": None,
        "bid_qty": None,
        "ask_qty": None,
        "depth": {"buy": [], "sell": []},
    }
    if mode in (2, 3):
        out.update({
            "last_traded_quantity": struct.unpack_from("<q", packet, 51)[0],
            "average_traded_price": struct.unpack_from("<q", packet, 59)[0] / 100.0,
            "volume": struct.unpack_from("<q", packet, 67)[0],
            "total_buy_quantity": struct.unpack_from("<d", packet, 75)[0],
            "total_sell_quantity": struct.unpack_from("<d", packet, 83)[0],
            "open": struct.unpack_from("<q", packet, 91)[0] / 100.0,
            "high": struct.unpack_from("<q", packet, 99)[0] / 100.0,
            "low": struct.unpack_from("<q", packet, 107)[0] / 100.0,
            "close": struct.unpack_from("<q", packet, 115)[0] / 100.0,
        })
    if mode == 3:
        out["last_traded_timestamp"] = struct.unpack_from("<q", packet, 123)[0]
        out["oi"] = struct.unpack_from("<q", packet, 131)[0]
        # Bytes 139-146 are explicitly documented as a dummy/garbage field.
        buys, sells = [], []
        for index in range(10):
            offset = 147 + index * 20
            flag = struct.unpack_from("<H", packet, offset)[0]
            quantity = struct.unpack_from("<q", packet, offset + 2)[0]
            price = struct.unpack_from("<q", packet, offset + 10)[0] / 100.0
            orders = struct.unpack_from("<H", packet, offset + 18)[0]
            level = {"quantity": quantity, "price": price, "orders": orders}
            # Protocol documentation: 1=buy, 0=sell. Do not copy the SDK's
            # reversed output labels.
            (buys if flag == 1 else sells).append(level)
        out["depth"] = {"buy": buys, "sell": sells}
        out["bid"] = buys[0]["price"] if buys else None
        out["ask"] = sells[0]["price"] if sells else None
        out["bid_qty"] = buys[0]["quantity"] if buys else None
        out["ask_qty"] = sells[0]["quantity"] if sells else None
        out["upper_circuit"] = struct.unpack_from("<q", packet, 347)[0] / 100.0
        out["lower_circuit"] = struct.unpack_from("<q", packet, 355)[0] / 100.0
        out["week_high"] = struct.unpack_from("<q", packet, 363)[0] / 100.0
        out["week_low"] = struct.unpack_from("<q", packet, 371)[0] / 100.0
    return out


class AngelOneMarketStream:
    def __init__(self, client):
        self.client = client
        self._stop = threading.Event()
        self._resubscribe = threading.Event()
        self._thread = None
        self._lock = threading.RLock()
        self._quotes = {}
        self._keys = []
        self._base_keys = []
        self._desired = {}
        self._active = {}
        self._last_sequence = {}
        self._last_exchange_ts = {}
        self._bars = defaultdict(lambda: deque(maxlen=3000))
        self._current = {}
        self._last_cumulative_volume = {}
        self._session_day = {}
        self._gap_pending = set()
        self.connected = False
        self.last_message_at = None
        self.last_quote_at = None
        self.last_exchange_ts_ms = 0
        self.last_pong_at = None
        self.last_error = ""
        self.reconnects = 0
        self.ticks = 0
        self.invalid_packets = 0
        self.out_of_order_packets = 0
        self.subscription_errors = 0
        self.last_subscription_error = ""
        self._subscriptions_used = 0

    def start(self, instrument_keys):
        # Preserve the original 150-underlying priority set after a worker
        # restart. A daily universe refresh is explicitly rebased by Engine.
        self.set_keys(instrument_keys, initial=not bool(self._base_keys))
        if not self._keys or (self._thread is not None and self._thread.is_alive()):
            return
        # If the process joins after the session has started, cumulative day
        # volume cannot be assigned to the current 5m bucket reliably.
        now = datetime.now(IST).time()
        if SESSION_START <= (now.hour, now.minute) < SESSION_END:
            with self._lock:
                self._gap_pending.update(self._base_keys)
        self._stop.clear()
        self._resubscribe.clear()
        self._thread = threading.Thread(
            target=lambda: asyncio.run(self._run()),
            name="angelone-market-feed",
            daemon=True,
        )
        self._thread.start()

    def set_keys(self, instrument_keys, initial=False):
        ordered = list(dict.fromkeys(
            str(key) for key in instrument_keys
            if key and parse_instrument_key(str(key))[0] in EXCHANGE_TYPES
        ))
        with self._lock:
            if initial or not self._base_keys:
                self._base_keys = list(ordered)
            base = [key for key in self._base_keys if key in ordered]
            dynamic = [key for key in ordered if key not in set(base)]
            slots = max(0, SUBSCRIPTION_LIMIT - len(base))
            if len(dynamic) > slots:
                dynamic = dynamic[-slots:] if slots else []
                log.warning("Angel One subscription cap: retained %d base + %d option tokens",
                            len(base), len(dynamic))
            accepted = base + dynamic
            desired = {}
            for key in accepted:
                exchange, token = parse_instrument_key(key)
                exchange_type = EXCHANGE_TYPES.get(exchange or "")
                if exchange_type is None or not token:
                    continue
                mode = self.client.mode_for_key(key)
                desired[key] = {
                    "mode": mode, "exchange": exchange, "exchange_type": exchange_type,
                    "token": token,
                }
            changed = desired != self._desired
            removed = set(self._desired) - set(desired)
            self._keys = accepted
            self._desired = desired
            if removed:
                for key in removed:
                    self._quotes.pop(key, None)
                    self._last_sequence.pop(key, None)
                    self._last_exchange_ts.pop(key, None)
            if changed:
                self.last_quote_at = None
        if changed and self._thread is not None and self._thread.is_alive():
            self._resubscribe.set()

    def stop(self):
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)
        with self._lock:
            self.connected = False

    def quote(self, instrument_key):
        with self._lock:
            value = self._quotes.get(instrument_key)
            return dict(value) if value is not None else None

    def wait_for_quotes(self, instrument_keys, max_age_sec=20.0,
                        timeout_sec=2.0, poll_sec=0.1):
        keys = list(dict.fromkeys(key for key in instrument_keys if key))
        deadline = time.monotonic() + max(0.0, float(timeout_sec))
        while True:
            now_ms = time.time() * 1000.0
            fresh = {}
            for key in keys:
                quote = self.quote(key)
                if not quote:
                    continue
                try:
                    age = (now_ms - float(quote.get("exchange_ts_ms") or 0)) / 1000.0
                except (TypeError, ValueError):
                    continue
                if 0 <= age <= max_age_sec:
                    fresh[key] = quote
            if len(fresh) == len(keys) or time.monotonic() >= deadline:
                return fresh
            time.sleep(min(max(0.01, poll_sec), max(0.0, deadline - time.monotonic())))

    def candles_frame(self, key):
        with self._lock:
            rows = list(self._bars.get(key, ()))
        if not rows:
            return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
        frame = pd.DataFrame(rows).set_index("timestamp").sort_index()
        return frame[["open", "high", "low", "close", "volume"]]

    def diagnostics(self):
        with self._lock:
            connected = self.connected
            active_items = dict(self._active)
            desired_count = len(self._desired)
            key_count = len(active_items)
            base_keys = list(self._base_keys)
            now_ms = time.time() * 1000.0
            fresh_underlying_count = sum(
                1 for key in base_keys
                if key in self._quotes
                and 0 <= (now_ms - float(self._quotes[key].get("exchange_ts_ms") or 0)) / 1000.0 <= 120
            )
            ticks = self.ticks
            reconnects = self.reconnects
            last_message = self.last_message_at
            last_quote = self.last_quote_at
            last_exchange_ts_ms = self.last_exchange_ts_ms
            last_error = self.last_error
            pong = self.last_pong_at
            invalid = self.invalid_packets
            out_of_order = self.out_of_order_packets
            sub_errors = self.subscription_errors
            sub_error = self.last_subscription_error
            mode_counts = {
                "quote": sum(item["mode"] == QUOTE_MODE for item in active_items.values()),
                "snap_quote": sum(item["mode"] == SNAP_QUOTE_MODE for item in active_items.values()),
            }
        return {
            "provider": "angelone",
            "connected": connected,
            "thread_alive": bool(self._thread and self._thread.is_alive()),
            "subscribed_symbols": key_count,
            "active_subscriptions": key_count,
            "desired_subscriptions": desired_count,
            "base_underlyings": len(base_keys),
            "fresh_underlyings": fresh_underlying_count,
            "subscriptions_used": key_count,
            "subscription_limit": SUBSCRIPTION_LIMIT,
            "mode_counts": mode_counts,
            "ticks": ticks,
            "reconnects": reconnects,
            "invalid_packets": invalid,
            "out_of_order_packets": out_of_order,
            "subscription_errors": sub_errors,
            "last_subscription_error": sub_error,
            "last_message_at": last_message,
            "last_message_age_sec": _age_seconds(last_message),
            "last_quote_at": last_quote,
            "last_quote_age_sec": (
                round((time.time() * 1000.0 - last_exchange_ts_ms) / 1000.0, 2)
                if last_exchange_ts_ms else None
            ),
            "last_quote_received_age_sec": _age_seconds(last_quote),
            "last_pong_at": pong,
            "last_pong_age_sec": _age_seconds(pong),
            "last_error": last_error,
            "every_tick_guaranteed": False,
            "candle_source": "websocket_completed_5m",
        }

    def _consume(self, packet):
        try:
            parsed = parse_binary_packet(packet)
            key = f"ANGEL:{self._exchange_name(parsed['exchange_type'])}:{parsed['token']}"
            stamp = int(parsed["exchange_ts_ms"] or 0)
            if stamp <= 0 or not math.isfinite(float(parsed["ltp"])) or parsed["ltp"] <= 0:
                self.invalid_packets += 1
                return
            sequence = int(parsed.get("sequence_number") or 0)
            with self._lock:
                previous_stamp = self._last_exchange_ts.get(key, 0)
                previous_sequence = self._last_sequence.get(key, 0)
                # SmartAPI documents that index sequence numbers are absent.
                if stamp < previous_stamp:
                    self.out_of_order_packets += 1
                    return
                if sequence > 0:
                    if sequence <= previous_sequence:
                        self.out_of_order_packets += 1
                        return
                elif stamp <= previous_stamp:
                    self.out_of_order_packets += 1
                    return
                self._last_exchange_ts[key] = stamp
                if sequence > 0:
                    self._last_sequence[key] = sequence
                quote = dict(parsed)
                quote.update({
                    "instrument_token": key,
                    "received_at": _iso_now(),
                    "timestamp": stamp,
                    "last_price": parsed["ltp"],
                })
                self._quotes[key] = quote
                self.ticks += 1
                self.last_quote_at = _iso_now()
                self.last_exchange_ts_ms = max(self.last_exchange_ts_ms, stamp)
                self.last_message_at = self.last_quote_at
                base = key in self._base_keys
            if base and parsed["subscription_mode"] == QUOTE_MODE:
                self._update_candle(key, parsed, stamp)
        except Exception as exc:
            self.invalid_packets += 1
            log.debug("Angel One packet rejected: %s", type(exc).__name__)

    @staticmethod
    def _exchange_name(exchange_type):
        return {1: "NSE", 2: "NFO", 3: "BSE", 4: "BFO", 5: "MCX",
                7: "NCX", 13: "CDS"}.get(int(exchange_type), "UNKNOWN")

    def _update_candle(self, key, quote, stamp_ms):
        stamp = datetime.fromtimestamp(stamp_ms / 1000.0, tz=timezone.utc).astimezone(IST)
        if stamp.weekday() >= 5:
            return
        if (stamp.hour, stamp.minute) < SESSION_START or (stamp.hour, stamp.minute) >= SESSION_END:
            # A post-close exchange update may close the final 15:25 bar.
            if (stamp.hour, stamp.minute) >= SESSION_END:
                with self._lock:
                    current = self._current.get(key)
                    if current and current["timestamp"] + timedelta(minutes=5) <= stamp:
                        if not current.get("incomplete_reason"):
                            self._bars[key].append({k: current[k] for k in
                                ("timestamp", "open", "high", "low", "close", "volume")})
                        self._current.pop(key, None)
            return
        bucket_minute = stamp.minute - stamp.minute % 5
        bucket = stamp.replace(minute=bucket_minute, second=0, microsecond=0)
        day = stamp.date()
        cumulative = quote.get("volume")
        try:
            cumulative = int(cumulative) if cumulative is not None else None
        except (TypeError, ValueError):
            cumulative = None
        with self._lock:
            previous_day = self._session_day.get(key)
            if previous_day != day:
                self._session_day[key] = day
                self._current.pop(key, None)
                self._last_cumulative_volume.pop(key, None)
                # Preserve a startup-after-open marker when this is the first
                # day observed by this process, but discard a marker carried
                # across an overnight session boundary.
                if previous_day is not None:
                    self._gap_pending.discard(key)
            previous_volume = self._last_cumulative_volume.get(key)
            volume_problem = None
            if cumulative is None or cumulative < 0:
                volume_delta = 0.0
                volume_problem = "missing_cumulative_volume"
            elif previous_volume is None:
                # First cumulative-volume snapshot is safe only in the opening
                # 09:15 bucket. Later first snapshots include earlier buckets.
                volume_delta = float(cumulative) if bucket.hour == 9 and bucket.minute == 15 else 0.0
                if bucket.hour != 9 or bucket.minute != 15:
                    volume_problem = "initial_cumulative_volume_baseline"
            elif cumulative < previous_volume:
                volume_delta = 0.0
                volume_problem = "cumulative_volume_reset"
            else:
                volume_delta = float(cumulative - previous_volume)

            current = self._current.get(key)
            if current is None:
                current = {
                    "timestamp": bucket, "open": quote["ltp"], "high": quote["ltp"],
                    "low": quote["ltp"], "close": quote["ltp"],
                    "volume": volume_delta,
                    "incomplete_reason": "feed_gap" if key in self._gap_pending else volume_problem,
                }
                self._current[key] = current
                self._gap_pending.discard(key)
            elif bucket == current["timestamp"]:
                current["high"] = max(current["high"], quote["ltp"])
                current["low"] = min(current["low"], quote["ltp"])
                current["close"] = quote["ltp"]
                current["volume"] += volume_delta
                if volume_problem:
                    current["incomplete_reason"] = current["incomplete_reason"] or volume_problem
            elif bucket > current["timestamp"]:
                expected = current["timestamp"] + timedelta(minutes=5)
                contiguous = bucket == expected
                if contiguous and not current.get("incomplete_reason"):
                    self._bars[key].append({k: current[k] for k in
                        ("timestamp", "open", "high", "low", "close", "volume")})
                # A gap means the cumulative-volume delta spans more than one
                # bucket. Discard the new bucket too and establish a fresh
                # volume baseline from its first exchange update.
                if not contiguous:
                    volume_delta = 0.0
                    volume_problem = "missing_intermediate_bucket"
                current = {
                    "timestamp": bucket, "open": quote["ltp"], "high": quote["ltp"],
                    "low": quote["ltp"], "close": quote["ltp"],
                    "volume": volume_delta,
                    "incomplete_reason": "feed_gap" if key in self._gap_pending else volume_problem,
                }
                self._current[key] = current
                self._gap_pending.discard(key)
            else:
                self.out_of_order_packets += 1
                return
            if cumulative is not None:
                self._last_cumulative_volume[key] = cumulative

    def _mark_gap(self):
        with self._lock:
            # The exchange sequence can restart after a reconnect. Preserve the
            # last exchange timestamp for stale-packet rejection, but reset the
            # sequence watermark and mark every base token's first post-reconnect
            # bar incomplete. Cached quotes are invalidated too: otherwise the
            # readiness probe can count pre-disconnect snapshots as fresh while
            # the new socket has not delivered any data yet.
            self._last_sequence.clear()
            self._quotes.clear()
            self.last_quote_at = None
            self.last_exchange_ts_ms = 0
            for key in self._base_keys:
                self._gap_pending.add(key)
            for key, current in self._current.items():
                current["incomplete_reason"] = current.get("incomplete_reason") or "websocket_disconnect"
                self._gap_pending.add(key)

    @staticmethod
    def _handshake_status(exc):
        status = getattr(exc, "status_code", None)
        if status is None:
            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None)
        try:
            return int(status) if status is not None else None
        except (TypeError, ValueError):
            return None

    async def _send_requests(self, ws, changes, action):
        grouped = defaultdict(lambda: defaultdict(list))
        with self._lock:
            desired = dict(self._desired)
            active = dict(self._active)
        for key in changes:
            item = active.get(key) if action == 0 else desired.get(key)
            if not item:
                continue
            grouped[item["mode"]][item["exchange_type"]].append(item["token"])
        for mode, exchanges in grouped.items():
            token_list = [
                {"exchangeType": exchange_type, "tokens": tokens}
                for exchange_type, tokens in exchanges.items() if tokens
            ]
            if not token_list:
                continue
            request = {
                "correlationID": uuid.uuid4().hex[:10],
                "action": action,
                "params": {"mode": mode, "tokenList": token_list},
            }
            await ws.send(json.dumps(request, separators=(",", ":")))
        with self._lock:
            if action == 0:
                for key in changes:
                    self._active.pop(key, None)
            else:
                current_desired = dict(self._desired)
                for key in changes:
                    if key in current_desired:
                        self._active[key] = current_desired[key]
            self._subscriptions_used = len(self._active)

    async def _sync_subscriptions(self, ws, full=False):
        with self._lock:
            desired = dict(self._desired)
            active = dict(self._active)
        removed = list(active) if full else [key for key in active if key not in desired or active[key] != desired[key]]
        if removed:
            await self._send_requests(ws, removed, 0)
        # Re-read after unsubscription so a token whose mode changed is
        # subscribed again with its new mode in the same sync pass.
        with self._lock:
            active_after_removal = dict(self._active)
        added = list(desired) if full else [key for key in desired if key not in active_after_removal]
        if added:
            await self._send_requests(ws, added, 1)

    async def _run(self):
        delay = 1.0
        auth_refresh_attempted = False
        while not self._stop.is_set():
            try:
                headers = self.client.websocket_headers()
                async with websockets.connect(
                    WS_URL, extra_headers=headers, ping_interval=None,
                    close_timeout=5, max_size=2 * 1024 * 1024,
                    open_timeout=15,
                ) as ws:
                    with self._lock:
                        self.connected = True
                        self.last_error = ""
                        self.last_pong_at = _iso_now()
                        self._active = {}
                    await self._sync_subscriptions(ws, full=True)
                    delay = 1.0
                    auth_refresh_attempted = False
                    last_ping = time.monotonic()
                    last_pong = last_ping
                    while not self._stop.is_set():
                        if self._resubscribe.is_set():
                            self._resubscribe.clear()
                            await self._sync_subscriptions(ws)
                        now = time.monotonic()
                        if now - last_ping >= 25.0:
                            await ws.send("ping")
                            last_ping = now
                        if now - last_pong > 55.0:
                            raise TimeoutError("Angel One heartbeat timeout (no pong for 55 seconds)")
                        try:
                            message = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        if isinstance(message, str):
                            if message.strip().lower() == "pong":
                                last_pong = time.monotonic()
                                self.last_pong_at = _iso_now()
                                self.last_message_at = self.last_pong_at
                                continue
                            if message.strip().lower() == "ping":
                                await ws.send("pong")
                                continue
                            try:
                                control = json.loads(message)
                                if control.get("errorCode"):
                                    self.subscription_errors += 1
                                    self.last_subscription_error = str(
                                        control.get("errorMessage") or control.get("errorCode")
                                    )[:180]
                                    log.error("Angel One subscription response: %s",
                                              self.last_subscription_error)
                            except Exception:
                                log.debug("Angel One text control message ignored")
                            continue
                        if isinstance(message, (bytes, bytearray)):
                            if message == b"\x00":
                                continue
                            self._consume(message)
            except Exception as exc:
                status = self._handshake_status(exc)
                with self._lock:
                    self.connected = False
                    self.last_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                    self.reconnects += 1
                    self._active = {}
                self._mark_gap()
                if self._stop.is_set():
                    break
                if status in (401, 403) and not auth_refresh_attempted:
                    auth_refresh_attempted = True
                    try:
                        self.client.refresh_auth()
                        delay = 1.0
                        continue
                    except Exception as auth_exc:
                        log.error("Angel One WebSocket auth refresh failed: %s",
                                  type(auth_exc).__name__)
                        delay = 60.0
                else:
                    delay = min(60.0, max(1.0, delay * 2.0))
                delay = min(60.0, delay + random.uniform(0.0, min(1.0, delay * 0.15)))
                await self._wait_or_stop(delay)

    async def _wait_or_stop(self, delay):
        deadline = asyncio.get_running_loop().time() + max(0.0, float(delay))
        while not self._stop.is_set():
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return
            await asyncio.sleep(min(0.2, remaining))
