from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from app.config import IST
from app.four_engine.candles import CandleBuilder
from app.four_engine.feed_adapter import LatestQuoteAdapter
from app.four_engine.indicators import (
    previous_day_levels, relative_volume, same_slot_volume_baseline, wilder_atr,
)
from app.four_engine.models import Candle, Tick


def _tick(key, local_time, price, volume, ts_ms=None):
    stamp = local_time.replace(tzinfo=IST)
    epoch = int(stamp.timestamp() * 1000) if ts_ms is None else ts_ms
    return Tick(key, stamp, epoch, price, cumulative_volume=volume)


class FakeStream:
    def __init__(self, quote):
        self.value = quote

    def quote(self, key):
        return self.value


def test_latest_quote_adapter_rejects_stale_and_reports_non_guaranteed_ticks():
    now = 1_800_000_000.0
    stream = FakeStream({
        "ltp": 100.0, "exchange_ts_ms": int((now - 2) * 1000),
        "volume": 50, "bid": 99.9, "ask": 100.1,
    })
    adapter = LatestQuoteAdapter(stream)
    tick = adapter.read("KEY", now_epoch=now)
    assert tick is not None
    assert tick.ltp == 100.0
    assert adapter.is_new_tick(tick) is True
    assert adapter.is_new_tick(tick) is False
    assert adapter.diagnostics()["every_tick_guaranteed"] is False

    stream.value["exchange_ts_ms"] = int((now - 10) * 1000)
    assert adapter.read("KEY", now_epoch=now) is None
    assert adapter.diagnostics()["stale_quote_reads"] == 1


def test_candle_builder_uses_exchange_buckets_and_cumulative_volume_delta():
    builder = CandleBuilder("KEY")
    first = _tick("KEY", datetime(2026, 12, 10, 9, 15), 100.0, 100)
    second = _tick("KEY", datetime(2026, 12, 10, 9, 17), 101.0, 125)
    third = _tick("KEY", datetime(2026, 12, 10, 9, 20), 102.0, 160)

    assert builder.on_tick(first) is None
    assert builder.on_tick(second) is None
    closed = builder.on_tick(third)

    assert closed is not None
    assert closed.start == datetime(2026, 12, 10, 9, 15, tzinfo=IST)
    assert closed.open == 100.0
    assert closed.high == 101.0
    assert closed.low == 100.0
    assert closed.close == 101.0
    assert closed.volume == 125.0
    assert closed.complete is True
    assert builder.current.start == datetime(2026, 12, 10, 9, 20, tzinfo=IST)
    assert builder.current.volume == 35.0


def test_candle_builder_ignores_preopen_duplicate_and_out_of_order_ticks():
    builder = CandleBuilder("KEY")
    preopen = _tick("KEY", datetime(2026, 12, 10, 9, 14), 100.0, 10)
    valid = _tick("KEY", datetime(2026, 12, 10, 9, 15), 100.0, 20)
    duplicate = _tick("KEY", datetime(2026, 12, 10, 9, 15), 101.0, 30,
                     ts_ms=valid.exchange_ts_ms)
    assert builder.on_tick(preopen) is None
    assert builder.on_tick(valid) is None
    assert builder.on_tick(duplicate) is None
    assert builder.rejected["preopen"] == 1
    assert builder.rejected["duplicate_or_out_of_order"] == 1


def test_reconnect_marks_affected_bucket_incomplete_until_rest_backfill():
    builder = CandleBuilder("KEY")
    builder.on_tick(_tick("KEY", datetime(2026, 12, 10, 9, 15), 100.0, 100))
    builder.mark_feed_gap()
    builder.on_tick(_tick("KEY", datetime(2026, 12, 10, 9, 17), 101.0, 120))
    builder.on_tick(_tick("KEY", datetime(2026, 12, 10, 9, 20), 102.0, 150))

    assert builder.closed_candles() == []
    assert datetime(2026, 12, 10, 9, 15, tzinfo=IST) in builder.incomplete_buckets

    frame = pd.DataFrame(
        [{"open": 100.0, "high": 101.0, "low": 99.5, "close": 100.5, "volume": 80.0}],
        index=pd.DatetimeIndex([pd.Timestamp("2026-12-10 09:15", tz=IST)]),
    )
    assert builder.backfill(frame) == 1
    assert len(builder.closed_candles()) == 1
    assert builder.closed_candles()[0].complete is True


def test_wilder_atr_carries_previous_close_and_requires_full_period():
    rows = [
        Candle("K", datetime(2026, 12, 1, 9, 15, tzinfo=IST),
               100, 102, 99, 101, 10, True)
        for _ in range(14)
    ]
    assert wilder_atr(rows, period=14) == pytest.approx(3.0)
    assert wilder_atr(rows[:13], period=14) is None


def test_same_slot_rvol_uses_ten_prior_sessions_and_elapsed_scaling():
    rows = []
    for day in range(1, 11):
        rows.append(Candle(
            "K", datetime(2026, 11, day, 9, 15, tzinfo=IST),
            100, 101, 99, 100, 1000, True,
        ))
    baseline = same_slot_volume_baseline(rows, datetime(2026, 11, 10, 9, 15).time())
    assert baseline == 1000.0
    assert relative_volume(500, baseline, 150) == pytest.approx(1.0)
    assert same_slot_volume_baseline(rows[:9], datetime(2026, 11, 10, 9, 15).time()) is None


def test_previous_day_levels_use_latest_prior_trading_session():
    rows = [
        Candle("K", datetime(2026, 12, 9, 9, 15, tzinfo=IST),
               100, 105, 98, 103, 100, True),
        Candle("K", datetime(2026, 12, 9, 9, 20, tzinfo=IST),
               103, 107, 101, 106, 100, True),
        Candle("K", datetime(2026, 12, 10, 9, 15, tzinfo=IST),
               106, 108, 105, 107, 100, True),
    ]
    levels = previous_day_levels(rows, datetime(2026, 12, 10).date())
    assert levels.previous_high == 107
    assert levels.previous_low == 98
    assert levels.previous_close == 106
