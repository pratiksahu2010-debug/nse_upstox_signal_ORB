import struct
from datetime import datetime, timedelta

from app.angelone_stream import (
    AngelOneMarketStream, parse_binary_packet,
    QUOTE_MODE, SNAP_QUOTE_MODE, SUBSCRIPTION_LIMIT,
)
from app.config import IST


def _packet(mode, token="12345", sequence=1, timestamp=1795000000000,
            ltp=12345, volume=100, oi=9000):
    size = {1: 51, 2: 123, 3: 379}[mode]
    data = bytearray(size)
    data[0] = mode
    data[1] = 1
    data[2:27] = token.encode().ljust(25, b"\x00")
    struct.pack_into("<q", data, 27, sequence)
    struct.pack_into("<q", data, 35, timestamp)
    struct.pack_into("<q", data, 43, ltp)
    if mode in (2, 3):
        struct.pack_into("<q", data, 51, 2)
        struct.pack_into("<q", data, 59, 12000)
        struct.pack_into("<q", data, 67, volume)
        struct.pack_into("<d", data, 75, 1000.0)
        struct.pack_into("<d", data, 83, 1100.0)
        struct.pack_into("<q", data, 91, 12000)
        struct.pack_into("<q", data, 99, 13000)
        struct.pack_into("<q", data, 107, 11000)
        struct.pack_into("<q", data, 115, 12500)
    if mode == 3:
        struct.pack_into("<q", data, 123, timestamp)
        struct.pack_into("<q", data, 131, oi)
        for index in range(5):
            off = 147 + index * 20
            struct.pack_into("<H", data, off, 1)
            struct.pack_into("<q", data, off + 2, 20 + index)
            struct.pack_into("<q", data, off + 10, 12340 - index)
            struct.pack_into("<H", data, off + 18, 2)
        for index in range(5):
            off = 147 + (index + 5) * 20
            struct.pack_into("<H", data, off, 0)
            struct.pack_into("<q", data, off + 2, 30 + index)
            struct.pack_into("<q", data, off + 10, 12350 + index)
            struct.pack_into("<H", data, off + 18, 3)
    return bytes(data)


def test_ltp_quote_and_snapquote_packet_sizes_and_price_scaling():
    ltp = parse_binary_packet(_packet(1))
    quote = parse_binary_packet(_packet(2))
    snap = parse_binary_packet(_packet(3))

    assert ltp["ltp"] == 123.45
    assert quote["subscription_mode"] == QUOTE_MODE
    assert quote["open"] == 120.0
    assert quote["volume"] == 100
    assert quote["oi"] is None
    assert snap["subscription_mode"] == SNAP_QUOTE_MODE
    assert snap["oi"] == 9000
    assert snap["bid"] == 123.40
    assert snap["ask"] == 123.50
    assert snap["bid_qty"] == 20
    assert snap["ask_qty"] == 30


def test_snapquote_depth_uses_protocol_buy_sell_flags_not_sdk_reversed_labels():
    snap = parse_binary_packet(_packet(3))
    assert len(snap["depth"]["buy"]) == 5
    assert len(snap["depth"]["sell"]) == 5
    assert snap["depth"]["buy"][0]["price"] == 123.40
    assert snap["depth"]["sell"][0]["price"] == 123.50


class FakeClient:
    def mode_for_key(self, key):
        return SNAP_QUOTE_MODE if ":NFO:" in key else QUOTE_MODE


def test_subscription_manager_reserves_underlyings_and_caps_dynamic_options():
    stream = AngelOneMarketStream(FakeClient())
    base = [f"ANGEL:NSE:{i}" for i in range(150)]
    options = [f"ANGEL:NFO:{i}" for i in range(900)]
    stream.set_keys(base, initial=True)
    stream.set_keys(base + options)

    assert len(stream._desired) == SUBSCRIPTION_LIMIT
    assert all(key in stream._desired for key in base)
    assert sum(item["mode"] == QUOTE_MODE for item in stream._desired.values()) == 150
    assert sum(item["mode"] == SNAP_QUOTE_MODE for item in stream._desired.values()) == 850


def test_quote_mode_stream_builds_only_contiguous_completed_5m_bars():
    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NSE:12345"
    stream._base_keys = [key]
    start = datetime(2026, 12, 10, 9, 15, 10, tzinfo=IST)
    stamps = [
        int(start.timestamp() * 1000),
        int((start + timedelta(minutes=2)).timestamp() * 1000),
        int((start + timedelta(minutes=5)).timestamp() * 1000),
    ]
    stream._consume(_packet(2, timestamp=stamps[0], sequence=1, volume=100, ltp=10000))
    stream._consume(_packet(2, timestamp=stamps[1], sequence=2, volume=110, ltp=10100))
    stream._consume(_packet(2, timestamp=stamps[2], sequence=3, volume=125, ltp=10200))

    frame = stream.candles_frame(key)
    assert len(frame) == 1
    assert frame.iloc[0]["open"] == 100.0
    assert frame.iloc[0]["high"] == 101.0
    assert frame.iloc[0]["low"] == 100.0
    assert frame.iloc[0]["close"] == 101.0
    assert frame.iloc[0]["volume"] == 110


def test_first_mid_session_cumulative_volume_snapshot_is_not_used_as_a_5m_bar():
    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NSE:12345"
    stream._base_keys = [key]
    start = datetime(2026, 12, 10, 10, 0, 10, tzinfo=IST)
    stamps = [
        int(start.timestamp() * 1000),
        int((start + timedelta(minutes=5)).timestamp() * 1000),
        int((start + timedelta(minutes=10)).timestamp() * 1000),
    ]
    stream._consume(_packet(2, timestamp=stamps[0], sequence=1, volume=1000, ltp=10000))
    stream._consume(_packet(2, timestamp=stamps[1], sequence=2, volume=1010, ltp=10100))
    assert stream.candles_frame(key).empty
    stream._consume(_packet(2, timestamp=stamps[2], sequence=3, volume=1025, ltp=10200))
    frame = stream.candles_frame(key)
    assert len(frame) == 1
    assert frame.iloc[0]["open"] == 101.0
    assert frame.iloc[0]["volume"] == 10


def test_missing_5m_bucket_does_not_promote_the_pre_gap_bar_or_contaminated_volume():
    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NSE:12345"
    stream._base_keys = [key]
    start = datetime(2026, 12, 10, 9, 15, 10, tzinfo=IST)
    stamps = [
        int(start.timestamp() * 1000),
        int((start + timedelta(minutes=10)).timestamp() * 1000),
        int((start + timedelta(minutes=15)).timestamp() * 1000),
        int((start + timedelta(minutes=20)).timestamp() * 1000),
    ]
    stream._consume(_packet(2, timestamp=stamps[0], sequence=1, volume=100, ltp=10000))
    stream._consume(_packet(2, timestamp=stamps[1], sequence=2, volume=120, ltp=10200))
    assert stream.candles_frame(key).empty
    stream._consume(_packet(2, timestamp=stamps[2], sequence=3, volume=130, ltp=10300))
    assert stream.candles_frame(key).empty
    stream._consume(_packet(2, timestamp=stamps[3], sequence=4, volume=140, ltp=10400))
    frame = stream.candles_frame(key)
    assert len(frame) == 1
    assert frame.iloc[0]["open"] == 103.0
    assert frame.iloc[0]["close"] == 103.0
    assert frame.iloc[0]["volume"] == 10


def test_bad_packet_length_is_rejected():
    import pytest
    with pytest.raises(ValueError):
        parse_binary_packet(b"\x01" * 20)


def test_websocket_auth_header_uses_raw_jwt_not_rest_bearer_prefix():
    from app.angelone import AngelOneClient

    client = AngelOneClient()
    client.credentials_configured = True
    client._jwt = "jwt-example"
    client._feed_token = "feed-example"
    client.ensure_session = lambda: True
    headers = client.websocket_headers()
    assert headers["Authorization"] == "jwt-example"
    assert headers["Authorization"] != "Bearer jwt-example"
    assert headers["x-feed-token"] == "feed-example"


def test_startup_after_open_keeps_first_partial_bar_incomplete_after_day_reset():
    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NSE:12345"
    stream._base_keys = [key]
    # AngelOneMarketStream.start() sets this when the process joins mid-session.
    stream._gap_pending.add(key)
    start = datetime(2026, 12, 10, 9, 15, 10, tzinfo=IST)
    first = int(start.timestamp() * 1000)
    second = int((start + timedelta(minutes=5)).timestamp() * 1000)
    third = int((start + timedelta(minutes=10)).timestamp() * 1000)

    stream._consume(_packet(2, timestamp=first, sequence=1, volume=100, ltp=10000))
    assert stream._current[key]["incomplete_reason"] == "feed_gap"
    stream._consume(_packet(2, timestamp=second, sequence=2, volume=110, ltp=10100))
    assert stream.candles_frame(key).empty
    stream._consume(_packet(2, timestamp=third, sequence=3, volume=120, ltp=10200))

    frame = stream.candles_frame(key)
    assert len(frame) == 1
    assert frame.index[0] == start.replace(minute=20, second=0, microsecond=0)
    assert frame.iloc[0]["volume"] == 10


def test_reconnect_invalidates_cached_quotes_before_readiness_can_count_them():
    import time

    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NSE:12345"
    stream._base_keys = [key]
    now_ms = int(time.time() * 1000)
    stream._quotes[key] = {"exchange_ts_ms": now_ms, "ltp": 100.0}
    stream.last_quote_at = datetime.now().astimezone().isoformat()
    stream.last_exchange_ts_ms = now_ms

    stream._mark_gap()
    health = stream.diagnostics()

    assert stream.quote(key) is None
    assert health["fresh_underlyings"] == 0
    assert health["last_quote_age_sec"] is None


def test_subscription_mode_change_unsubscribes_and_resubscribes_same_token():
    import asyncio
    import json

    class Socket:
        def __init__(self):
            self.messages = []

        async def send(self, message):
            self.messages.append(json.loads(message))

    stream = AngelOneMarketStream(FakeClient())
    key = "ANGEL:NFO:12345"
    stream._active[key] = {
        "mode": QUOTE_MODE, "exchange": "NFO", "exchange_type": 2, "token": "12345"
    }
    stream._desired[key] = {
        "mode": SNAP_QUOTE_MODE, "exchange": "NFO", "exchange_type": 2, "token": "12345"
    }
    socket = Socket()

    asyncio.run(stream._sync_subscriptions(socket))

    assert [message["action"] for message in socket.messages] == [0, 1]
    assert [message["params"]["mode"] for message in socket.messages] == [
        QUOTE_MODE, SNAP_QUOTE_MODE
    ]
    assert stream._active[key]["mode"] == SNAP_QUOTE_MODE


def test_websocket_auth_header_uses_raw_jwt_not_rest_bearer_prefix():
    from app.angelone import AngelOneClient

    client = AngelOneClient()
    client.credentials_configured = True
    client._jwt = "jwt-example"
    client._feed_token = "feed-example"
    client.ensure_session = lambda: True
    headers = client.websocket_headers()
    assert headers["Authorization"] == "jwt-example"
    assert headers["Authorization"] != "Bearer jwt-example"
    assert headers["x-feed-token"] == "feed-example"
