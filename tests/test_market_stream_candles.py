import asyncio
import json
from datetime import datetime, timedelta

import pandas as pd

from app import MarketDataFeedV3_pb2 as pb
from app.market_stream import IST, FeedAuthorizeError, UpstoxMarketStream, _BarBuilder

KEY = "NSE_EQ|TEST"
DAY = datetime(2026, 12, 11, tzinfo=IST)  # a Friday


def ms(h, m, s=0):
    return int(DAY.replace(hour=h, minute=m, second=s).timestamp() * 1000)


def feed(stream, key, ltp, ts, vtt):
    response = pb.FeedResponse()
    market = response.feeds[key].fullFeed.marketFF
    market.ltpc.ltp = ltp
    market.ltpc.ltt = ts
    market.vtt = vtt
    stream._consume(response.SerializeToString())


class _Client:
    def __init__(self, frame=None):
        self.frame = frame
        self.calls = []

    def intraday(self, key, interval=5):
        self.calls.append((key, interval))
        return self.frame


def test_contiguous_five_minute_bars_complete_with_volume_deltas():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.update(KEY, 103, 1500, ms(9, 17))
    b.update(KEY, 99, 1800, ms(9, 19, 59))
    b.update(KEY, 101, 2000, ms(9, 20, 1))  # closes 09:15
    b.update(KEY, 102, 2600, ms(9, 25, 1))  # closes 09:20
    frame = b.frame(KEY)
    assert list(frame.index.strftime("%H:%M")) == ["09:15", "09:20"]
    first = frame.iloc[0]
    assert (first.open, first.high, first.low, first.close) == (100, 103, 99, 99)
    assert first.volume == 1800  # first snapshot is only trusted in the 09:15 bucket
    assert frame.iloc[1].volume == 200  # 2000 - 1800, the 09:25 tick belongs to the next bar
    assert not b.dropped


def test_mid_session_start_drops_first_bar_and_records_it_as_missing():
    b = _BarBuilder(5)
    b.update(KEY, 100, 50_000, ms(10, 2))
    b.update(KEY, 101, 50_400, ms(10, 6))
    assert b.frame(KEY).empty
    assert b.dropped["initial_cumulative_volume_baseline"] == 1
    assert datetime(2026, 12, 11, 10, 0, tzinfo=IST) in b.missing[KEY]


def test_gap_bar_is_never_emitted_and_next_bar_is_clean():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.update(KEY, 101, 1200, ms(9, 21))  # 09:15 closes complete
    b.mark_gap([KEY])
    b.update(KEY, 102, 1500, ms(9, 26))  # current 09:20 was flagged, so dropped
    b.update(KEY, 103, 1700, ms(9, 31))
    stamps = [t.strftime("%H:%M") for t in b.frame(KEY).index]
    assert stamps == ["09:15"]
    assert b.dropped["websocket_disconnect"] == 1
    assert datetime(2026, 12, 11, 9, 20, tzinfo=IST) in b.missing[KEY]


def test_missing_intermediate_bucket_is_not_filled_with_a_stretched_bar():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.update(KEY, 101, 1300, ms(9, 36))  # 09:20..09:30 had no ticks
    b.update(KEY, 102, 1400, ms(9, 41))
    stamps = [t.strftime("%H:%M") for t in b.frame(KEY).index]
    assert stamps == ["09:15"]
    assert {t.strftime("%H:%M") for t in b.missing[KEY]} >= {"09:20", "09:25", "09:30"}


def test_flush_due_emits_quiet_bar_only_after_bucket_end():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.flush_due(ms(9, 19, 59))
    assert b.frame(KEY).empty
    b.flush_due(ms(9, 20, 3))
    assert len(b.frame(KEY)) == 1


def test_index_bars_are_complete_without_volume():
    b = _BarBuilder(5)
    b.update("NSE_INDEX|Nifty 50", 25000, None, ms(9, 15, 1))
    b.update("NSE_INDEX|Nifty 50", 25010, None, ms(9, 21))
    assert len(b.frame("NSE_INDEX|Nifty 50")) == 1


def test_rest_backfill_repairs_only_missing_closed_buckets():
    b = _BarBuilder(5)
    b.update(KEY, 100, 50_000, ms(10, 2))
    b.update(KEY, 101, 50_400, ms(10, 6))
    rest = pd.DataFrame(
        {"open": [100.0, 101.0], "high": [102.0, 103.0], "low": [99.0, 100.0],
         "close": [101.0, 102.0], "volume": [900.0, 800.0]},
        index=pd.DatetimeIndex([datetime(2026, 12, 11, 10, 0, tzinfo=IST),
                                datetime(2026, 12, 11, 10, 5, tzinfo=IST)]),
    )
    added = b.merge(KEY, rest, datetime(2026, 12, 11, 10, 7, tzinfo=IST))
    assert added == 1  # 10:05 is still forming at 10:07, and was never missing
    assert [t.strftime("%H:%M") for t in b.frame(KEY).index] == ["10:00"]
    assert not b.missing[KEY]


def test_candle_is_current_requires_latest_bar_and_no_gap():
    stream = UpstoxMarketStream(_Client())
    builder = stream._builders[5]
    builder.update(KEY, 100, 1000, ms(9, 15, 1))
    builder.update(KEY, 101, 1100, ms(9, 21))  # 09:15 closed, 09:20 still forming
    at = lambda h, m, s: datetime(2026, 12, 11, h, m, s, tzinfo=IST)
    assert stream.candle_is_current(KEY, now=at(9, 20, 1)) is True  # inside the grace window
    # 09:25:30: the 09:20 bar should exist by now but has not been closed, so it is stale
    assert stream.candle_is_current(KEY, now=at(9, 25, 30)) is False
    builder.flush_due(ms(9, 25, 30))
    assert stream.candle_is_current(KEY, now=at(9, 25, 30)) is True
    builder.mark_gap([KEY])
    assert stream.candle_is_current(KEY, now=at(9, 25, 30)) is False


def test_diagnostics_report_per_instrument_ticks_and_never_ticked_keys():
    stream = UpstoxMarketStream(_Client())
    stream.set_keys(["NSE_EQ|A", "NSE_EQ|B", "NSE_EQ|C"])
    feed(stream, "NSE_EQ|A", 10.0, ms(9, 15, 1), 100)
    feed(stream, "NSE_EQ|A", 10.5, ms(9, 15, 2), 120)
    feed(stream, "NSE_EQ|B", 20.0, ms(9, 15, 2), 100)
    health = stream.diagnostics()
    assert health["instruments_ticked"] == 2
    assert health["instruments_never_ticked"] == 1
    assert health["never_ticked_sample"] == ["NSE_EQ|C"]
    assert health["ticks_per_instrument_max"] == 2
    assert health["consume_ms_max"] >= 0


def test_authorize_rejection_does_not_latch_rest_client_and_reports_status():
    class Rejecting:
        def _get(self, path, retries=1, **kwargs):
            assert kwargs["latch_auth"] is False
            raise RuntimeError("optional endpoint auth error 403")

    stream = UpstoxMarketStream(Rejecting())
    try:
        stream._authorize()
    except FeedAuthorizeError as exc:
        assert exc.status_code == 403
        assert UpstoxMarketStream._handshake_status(exc) == 403
    else:
        raise AssertionError("expected FeedAuthorizeError")


class _FakeSocket:
    def __init__(self, stream, script):
        self.stream, self.script, self.sent = stream, script, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, payload):
        self.sent.append(json.loads(payload.decode()))

    async def recv(self):
        if self.script:
            action = self.script.pop(0)
            action()
        else:
            self.stream._stop.set()
        await asyncio.sleep(0)
        raise asyncio.TimeoutError


def test_key_change_sends_sub_unsub_delta_without_reconnecting(monkeypatch):
    import app.market_stream as market_stream

    class Client:
        def _get(self, path, retries=1, **kwargs):
            return {"data": {"authorized_redirect_uri": "wss://example.invalid/feed?code=x"}}

    stream = UpstoxMarketStream(Client())
    stream._thread = type("T", (), {"is_alive": lambda self: True})()
    stream.set_keys(["NSE_EQ|A", "NSE_EQ|B"])
    sockets = []

    def fake_connect(uri, **kwargs):
        sock = _FakeSocket(stream, [lambda: stream.set_keys(["NSE_EQ|B", "NSE_EQ|C"])])
        sockets.append(sock)
        return sock

    monkeypatch.setattr(market_stream.websockets, "connect", fake_connect)
    asyncio.run(stream._run())

    assert len(sockets) == 1  # one connection, no reconnect for a subscription change
    methods = [(m["method"], m["data"]["instrumentKeys"]) for m in sockets[0].sent]
    assert methods == [("sub", ["NSE_EQ|A", "NSE_EQ|B"]),
                       ("unsub", ["NSE_EQ|A"]),
                       ("sub", ["NSE_EQ|C"])]


def test_large_universe_is_subscribed_in_chunks(monkeypatch):
    import app.market_stream as market_stream

    class Client:
        def _get(self, path, retries=1, **kwargs):
            return {"data": {"authorized_redirect_uri": "wss://example.invalid/feed?code=x"}}

    stream = UpstoxMarketStream(Client())
    stream.set_keys([f"NSE_EQ|K{i:03d}" for i in range(222)])
    sockets = []

    def fake_connect(uri, **kwargs):
        sock = _FakeSocket(stream, [])
        sockets.append(sock)
        return sock

    monkeypatch.setattr(market_stream.websockets, "connect", fake_connect)
    monkeypatch.setattr(market_stream, "SUBSCRIBE_CHUNK", 100)
    asyncio.run(stream._run())
    sent = sockets[0].sent
    assert [len(m["data"]["instrumentKeys"]) for m in sent] == [100, 100, 22]
    assert all(m["data"]["mode"] == "full" for m in sent)


def test_backfill_once_uses_rest_for_missing_buckets_and_stops_on_error():
    rest = pd.DataFrame(
        {"open": [100.0], "high": [102.0], "low": [99.0], "close": [101.0], "volume": [900.0]},
        index=pd.DatetimeIndex([datetime(2026, 12, 11, 10, 0, tzinfo=IST)]),
    )
    client = _Client(rest)
    stream = UpstoxMarketStream(client)
    b5 = stream._builders[5]
    b5.update(KEY, 100, 50_000, ms(10, 2))
    b5.update(KEY, 101, 50_400, ms(10, 6))
    import app.market_stream as market_stream
    real = market_stream.datetime

    class FrozenDatetime(real):
        @classmethod
        def now(cls, tz=None):
            return real(2026, 12, 11, 10, 12, tzinfo=IST)

    market_stream.datetime = FrozenDatetime
    try:
        assert stream.backfill_once() == 1
    finally:
        market_stream.datetime = real
    assert (KEY, 5) in client.calls
    assert len(stream.candles_frame(KEY, 5)) == 1

    class Boom(_Client):
        def intraday(self, key, interval=5):
            raise RuntimeError("down")

    broken = UpstoxMarketStream(Boom())
    broken._builders[5].update(KEY, 100, 50_000, ms(10, 2))
    broken._builders[5].update(KEY, 101, 50_400, ms(10, 6))
    assert broken.backfill_once() == 0
    assert broken.backfill_errors == 1


# --------------------------------------------------------------------------- optimisation tests
def test_integer_bucket_maths_matches_wall_clock_and_skips_weekends():
    b = _BarBuilder(5)
    saturday = int(datetime(2026, 12, 12, 10, 0, tzinfo=IST).timestamp() * 1000)
    b.update(KEY, 100, 1000, saturday)
    assert not b.current  # weekend tick ignored
    pre_open = ms(9, 14, 59)
    b.update(KEY, 100, 1000, pre_open)
    assert not b.current  # before 09:15
    b.update(KEY, 100, 1000, ms(9, 15, 0))
    assert b.current[KEY]["timestamp"] == datetime(2026, 12, 11, 9, 15, tzinfo=IST)
    b.update(KEY, 101, 1100, ms(15, 29, 59))
    assert b.current[KEY]["timestamp"] == datetime(2026, 12, 11, 15, 25, tzinfo=IST)
    b.update(KEY, 101, 1200, ms(15, 30, 1))  # post-close tick closes the final bar
    assert KEY not in b.current


def test_late_tick_for_a_flushed_bucket_does_not_create_a_duplicate_bar():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.flush_due(ms(9, 20, 3))
    assert len(b.frame(KEY)) == 1
    b.update(KEY, 105, 1200, ms(9, 19, 59))  # arrives after the flush
    assert b.out_of_order == 1
    assert len(b.frame(KEY)) == 1 and KEY not in b.current


def test_frame_cache_is_reused_invalidated_and_returns_private_copies():
    b = _BarBuilder(5)
    b.update(KEY, 100, 1000, ms(9, 15, 1))
    b.update(KEY, 101, 1100, ms(9, 21))
    first = b.frame(KEY)
    assert len(first) == 1 and KEY in b._cache
    first.loc[first.index[0], "close"] = -1  # caller mutation must not leak into the cache
    assert b.frame(KEY).iloc[0].close == 100
    b.update(KEY, 102, 1200, ms(9, 26))  # closes 09:20 -> cache invalidated
    assert KEY not in b._cache
    assert len(b.frame(KEY)) == 2


def test_index_keys_use_ltpc_and_stocks_use_full(monkeypatch):
    import app.market_stream as market_stream

    class Client:
        def _get(self, path, retries=1, **kwargs):
            return {"data": {"authorized_redirect_uri": "wss://example.invalid/feed?code=x"}}

    stream = UpstoxMarketStream(Client())
    stream.set_keys(["NSE_INDEX|Nifty 50", "NSE_EQ|A", "NSE_FO|OPT1"])
    sockets = []

    def fake_connect(uri, **kwargs):
        sock = _FakeSocket(stream, [])
        sock.kwargs = kwargs
        sockets.append(sock)
        return sock

    monkeypatch.setattr(market_stream.websockets, "connect", fake_connect)
    asyncio.run(stream._run())
    modes = {m["data"]["mode"]: m["data"]["instrumentKeys"] for m in sockets[0].sent}
    assert modes == {"full": ["NSE_EQ|A", "NSE_FO|OPT1"], "ltpc": ["NSE_INDEX|Nifty 50"]}
    assert sockets[0].kwargs["compression"] is None
    assert sockets[0].kwargs["max_queue"] == market_stream.WS_MAX_QUEUE


def test_frames_flow_through_inbox_and_worker_into_quotes_and_bars(monkeypatch):
    import app.market_stream as market_stream

    def payload(ltp, ts, vtt):
        response = pb.FeedResponse()
        market = response.feeds[KEY].fullFeed.marketFF
        market.ltpc.ltp, market.ltpc.ltt, market.vtt = ltp, ts, vtt
        return response.SerializeToString()

    class Client:
        def _get(self, path, retries=1, **kwargs):
            return {"data": {"authorized_redirect_uri": "wss://example.invalid/feed?code=x"}}

    stream = UpstoxMarketStream(Client())
    stream.set_keys([KEY])
    frames = [payload(100.0, ms(9, 15, 1), 1000), payload(101.0, ms(9, 21), 1300)]

    class Socket(_FakeSocket):
        async def recv(self):
            if frames:
                return frames.pop(0)
            for _ in range(100):  # let the worker finish before ending the session
                if stream._inbox.unfinished_tasks == 0:
                    break
                await asyncio.sleep(0.01)
            stream._stop.set()
            raise asyncio.TimeoutError

    monkeypatch.setattr(market_stream.websockets, "connect",
                        lambda uri, **kw: Socket(stream, []))
    asyncio.run(stream._run())
    assert stream.quote(KEY)["ltp"] == 101.0
    assert stream.diagnostics()["ticks"] == 2
    assert len(stream.candles_frame(KEY, 5)) == 1
    assert stream._worker is None  # worker stopped on shutdown


def test_inbox_overflow_drops_frame_marks_gap_and_counts(monkeypatch):
    import app.market_stream as market_stream

    monkeypatch.setattr(market_stream, "INBOX_MAX", 16)
    stream = UpstoxMarketStream(_Client())
    stream._inbox = market_stream.queue.Queue(maxsize=1)
    stream.set_keys([KEY])
    stream._builders[5].update(KEY, 100, 1000, ms(9, 15, 1))
    stream._enqueue(b"one")
    stream._enqueue(b"two")  # inbox full
    health = stream.diagnostics()
    assert health["inbox_overflows"] == 1
    assert KEY in stream._builders[5].gap_pending
    assert stream._builders[5].current[KEY]["incomplete_reason"] == "websocket_disconnect"


def test_websocket_internal_backlog_full_is_treated_as_a_gap(monkeypatch):
    import app.market_stream as market_stream

    monkeypatch.setattr(market_stream, "WS_MAX_QUEUE", 8)
    stream = UpstoxMarketStream(_Client())
    stream.set_keys([KEY])
    stream._builders[5].update(KEY, 100, 1000, ms(9, 15, 1))
    ws = type("W", (), {"messages": [b"x"] * 3})()
    stream._check_ws_backlog(ws)
    assert stream.ws_queue_full == 0
    ws.messages = [b"x"] * 7
    stream._check_ws_backlog(ws)
    assert stream.ws_queue_full == 1 and KEY in stream._builders[5].gap_pending


def test_flush_waits_for_inbox_to_drain(monkeypatch):
    import time as real_time

    stream = UpstoxMarketStream(_Client())
    stream._builders[5].update(KEY, 100, 1000, ms(9, 15, 1))
    stream.connected = True
    stream._last_msg_mono = real_time.monotonic()
    monkeypatch.setattr("app.market_stream.time.time", lambda: ms(9, 25, 30) / 1000.0)
    stream._inbox.put(b"pending")  # a received frame not yet applied
    stream._housekeeping()
    assert stream._builders[5].frame(KEY).empty
    stream._inbox.get()
    stream._inbox.task_done()
    stream._housekeeping()
    assert len(stream._builders[5].frame(KEY)) == 1


def test_reconnect_backoff_is_jittered_and_still_grows_when_flapping(monkeypatch):
    import app.market_stream as market_stream

    class Client:
        def _get(self, path, retries=1, **kwargs):
            raise RuntimeError("network down")

    stream = UpstoxMarketStream(Client())
    stream.set_keys([KEY])
    waits = []

    async def fake_wait(delay):
        waits.append(delay)
        if len(waits) == 4:
            stream._stop.set()

    monkeypatch.setattr(stream, "_wait_or_stop", fake_wait)
    asyncio.run(stream._run())
    base = [1.0, 2.0, 4.0, 8.0]
    for got, expected in zip(waits, base):
        assert 0.8 * expected <= got <= 1.2 * expected
    assert len(set(waits)) == len(waits)


def test_one_minute_bars_can_be_disabled(monkeypatch):
    import app.market_stream as market_stream

    monkeypatch.setattr(market_stream, "BUILD_1M", False)
    stream = UpstoxMarketStream(_Client())
    assert list(stream._builders) == [5]
    feed(stream, KEY, 10.0, ms(9, 15, 1), 100)
    health = stream.diagnostics()
    assert health["one_minute_bars_enabled"] is False
    assert stream.candles_frame(KEY, 1).empty
