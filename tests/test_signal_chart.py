from types import SimpleNamespace
import struct

import pandas as pd

from app.signal_chart import render_signal_chart


def _signal(frame):
    signal = SimpleNamespace(
        entry=101.0,
        sl=98.0,
        tp1=104.0,
        tp2=107.0,
        chart_data=frame,
    )
    return signal


def test_render_signal_chart_returns_valid_png_with_ohlcv():
    index = pd.date_range("2026-12-10 09:15", periods=30, freq="5min", tz="Asia/Kolkata")
    close = [100 + i * 0.1 for i in range(30)]
    frame = pd.DataFrame({
        "open": [x - 0.15 for x in close],
        "high": [x + 0.35 for x in close],
        "low": [x - 0.35 for x in close],
        "close": close,
        "volume": [1000 + i * 10 for i in range(30)],
        "ema9": close,
        "ema21": [x - 0.2 for x in close],
        "vwap": [x - 0.1 for x in close],
    }, index=index)

    image = render_signal_chart(_signal(frame))

    assert image.startswith(b"\x89PNG\r\n\x1a\n")
    assert struct.unpack(">II", image[16:24]) == (1100, 680)


def test_render_signal_chart_skips_insufficient_candles():
    index = pd.date_range("2026-12-10 09:15", periods=4, freq="5min", tz="Asia/Kolkata")
    frame = pd.DataFrame({
        "open": [100, 101, 102, 103],
        "high": [101, 102, 103, 104],
        "low": [99, 100, 101, 102],
        "close": [100.5, 101.5, 102.5, 103.5],
    }, index=index)

    assert render_signal_chart(_signal(frame)) is None
