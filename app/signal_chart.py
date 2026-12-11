"""Dependency-free PNG candlestick charts for Telegram signal alerts."""
import math
import struct
import zlib

import pandas as pd


def _chunk(kind: bytes, payload: bytes) -> bytes:
    body = kind + payload
    return struct.pack(">I", len(payload)) + body + struct.pack(">I", zlib.crc32(body) & 0xffffffff)


def _png(width: int, height: int, pixels: bytearray) -> bytes:
    rows = b"".join(b"\x00" + pixels[y * width * 3:(y + 1) * width * 3] for y in range(height))
    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", struct.pack(">2I5B", width, height, 8, 2, 0, 0, 0))
        + _chunk(b"IDAT", zlib.compress(rows, 6))
        + _chunk(b"IEND", b"")
    )


def _line(pixels, width, height, x0, y0, x1, y1, color, dashed=False, thickness=1):
    dx, dy = abs(x1 - x0), abs(y1 - y0)
    sx, sy = (1 if x0 < x1 else -1), (1 if y0 < y1 else -1)
    err, step = dx - dy, 0
    while True:
        if not dashed or (step // 7) % 2 == 0:
            for oy in range(-(thickness // 2), thickness // 2 + 1):
                for ox in range(-(thickness // 2), thickness // 2 + 1):
                    x, y = x0 + ox, y0 + oy
                    if 0 <= x < width and 0 <= y < height:
                        i = (y * width + x) * 3
                        pixels[i:i + 3] = bytes(color)
        if x0 == x1 and y0 == y1:
            break
        e2 = 2 * err
        if e2 > -dy:
            err -= dy
            x0 += sx
        if e2 < dx:
            err += dx
            y0 += sy
        step += 1


def _rect(pixels, width, height, x0, y0, x1, y1, color):
    x0, x1 = max(0, min(x0, x1)), min(width - 1, max(x0, x1))
    y0, y1 = max(0, min(y0, y1)), min(height - 1, max(y0, y1))
    if x1 < x0 or y1 < y0:
        return
    row = bytes(color) * (x1 - x0 + 1)
    for y in range(y0, y1 + 1):
        start = (y * width + x0) * 3
        pixels[start:start + len(row)] = row


def render_signal_chart(signal, candles=None, width=1100, height=680):
    """Render recent completed OHLCV candles plus signal levels as a PNG byte string."""
    frame = candles if candles is not None else getattr(signal, "chart_data", None)
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return None
    required = {"open", "high", "low", "close"}
    if not required.issubset(frame.columns):
        return None
    frame = frame.tail(60).copy()
    for name in required:
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    frame = frame.dropna(subset=list(required))
    if len(frame) < 5:
        return None

    left, right, top, bottom = 58, width - 28, 28, 500
    vol_top, vol_bottom = 530, height - 34
    highs = frame["high"].astype(float).tolist()
    lows = frame["low"].astype(float).tolist()
    hi = max(max(highs), float(signal.tp2), float(signal.entry), float(signal.sl))
    lo = min(min(lows), float(signal.tp2), float(signal.entry), float(signal.sl))
    pad = max((hi - lo) * 0.08, abs(hi) * 0.0005, 0.01)
    hi, lo = hi + pad, lo - pad
    plot_h = bottom - top
    def py(price):
        return int(round(bottom - (float(price) - lo) / (hi - lo) * plot_h))

    pixels = bytearray([250, 251, 253] * (width * height))
    grid = (225, 230, 237)
    for n in range(7):
        y = top + n * plot_h // 6
        _line(pixels, width, height, left, y, right, y, grid)
    _line(pixels, width, height, left, top, left, bottom, (150, 160, 174))
    _line(pixels, width, height, left, bottom, right, bottom, (150, 160, 174))

    # Volume bars are scaled independently and stay below the price plot.
    volumes = pd.to_numeric(frame["volume"], errors="coerce").fillna(0).clip(lower=0).tolist() if "volume" in frame else [0] * len(frame)
    max_vol = max(volumes) if volumes else 0
    n = len(frame)
    slot = (right - left) / n
    body_w = max(4, min(12, int(slot * 0.58)))
    for i, (_, candle) in enumerate(frame.iterrows()):
        x = int(left + (i + 0.5) * slot)
        op, cl = float(candle["open"]), float(candle["close"])
        color = (20, 155, 105) if cl >= op else (220, 72, 82)
        _line(pixels, width, height, x, py(candle["high"]), x, py(candle["low"]), color, thickness=2)
        y1, y2 = sorted((py(op), py(cl)))
        _rect(pixels, width, height, x - body_w // 2, y1, x + body_w // 2, max(y1 + 2, y2), color)
        if max_vol > 0:
            vh = int((float(volumes[i]) / max_vol) * (vol_bottom - vol_top))
            _rect(pixels, width, height, int(x - body_w // 2), vol_bottom - vh,
                  int(x + body_w // 2), vol_bottom, (168, 184, 203))

    # Optional trend overlays from the already-computed indicator frame.
    overlays = [
        ("ema9", (42, 113, 210)),
        ("ema21", (143, 91, 190)),
        ("vwap", (205, 145, 35)),
    ]
    for name, color in overlays:
        if name not in frame.columns:
            continue
        vals = pd.to_numeric(frame[name], errors="coerce").tolist()
        prev = None
        for i, value in enumerate(vals):
            if value is None or not math.isfinite(float(value)):
                prev = None
                continue
            point = (int(left + (i + 0.5) * slot), py(value))
            if prev:
                _line(pixels, width, height, prev[0], prev[1], point[0], point[1], color, thickness=2)
            prev = point

    # Horizontal risk/target levels; colors are intentionally distinct.
    for value, color in [
        (signal.entry, (35, 105, 205)),
        (signal.sl, (214, 58, 72)),
        (signal.tp1, (18, 145, 94)),
        (signal.tp2, (16, 112, 78)),
    ]:
        _line(pixels, width, height, left, py(value), right, py(value), color, dashed=True, thickness=2)

    _line(pixels, width, height, left, vol_top, right, vol_top, (205, 211, 220))
    return _png(width, height, pixels)
