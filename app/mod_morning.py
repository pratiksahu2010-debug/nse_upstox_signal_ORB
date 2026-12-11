"""Morning Opening-Range Trend Breakout engine (source strategy, signal-only)."""
import numpy as np
import pandas as pd
from .common import Signal, round_tick
from .config import MORNING

OHLCV = ("open", "high", "low", "close", "volume")


def compute_indicators(df: pd.DataFrame) -> pd.DataFrame:
    d = df.loc[:, list(OHLCV)].copy().sort_index()
    d["date"] = d.index.date
    tp = (d["high"] + d["low"] + d["close"]) / 3.0
    pv = (tp * d["volume"]).groupby(d["date"]).cumsum()
    vv = d["volume"].groupby(d["date"]).cumsum().replace(0, np.nan)
    d["vwap"] = pv / vv
    d["ema_f"] = d["close"].ewm(span=MORNING.ema_fast, adjust=False).mean()
    d["ema_s"] = d["close"].ewm(span=MORNING.ema_slow, adjust=False).mean()
    delta = d["close"].diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / MORNING.rsi_len, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / MORNING.rsi_len, adjust=False).mean()
    rs = gain / loss.replace(0, np.nan)
    d["rsi"] = 100 - 100 / (1 + rs)
    d.loc[(loss == 0) & (gain > 0), "rsi"] = 100.0
    d.loc[(loss == 0) & (gain == 0), "rsi"] = 50.0
    prev_close = d["close"].shift()
    tr = pd.concat([d["high"] - d["low"], (d["high"] - prev_close).abs(),
                    (d["low"] - prev_close).abs()], axis=1).max(axis=1)
    d["atr"] = tr.ewm(alpha=1 / MORNING.atr_len, adjust=False).mean()
    up, down = d["high"].diff(), -d["low"].diff()
    plus_dm = pd.Series(np.where((up > down) & (up > 0), up, 0.0), index=d.index)
    minus_dm = pd.Series(np.where((down > up) & (down > 0), down, 0.0), index=d.index)
    plus_di = 100 * plus_dm.ewm(alpha=1 / MORNING.adx_len, adjust=False).mean() / d["atr"]
    minus_di = 100 * minus_dm.ewm(alpha=1 / MORNING.adx_len, adjust=False).mean() / d["atr"]
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    d["adx"] = dx.fillna(0).ewm(alpha=1 / MORNING.adx_len, adjust=False).mean()
    slots = pd.Series(d.index.strftime("%H:%M"), index=d.index)
    d["rvol_avg"] = d.groupby(slots)["volume"].transform(
        lambda values: values.shift(1).rolling(MORNING.rvol_days, min_periods=3).mean()
    )
    d["rvol"] = d["volume"] / d["rvol_avg"].replace(0, np.nan)
    return d


def evaluate(info, raw: pd.DataFrame):
    if raw is None or len(raw) < 50 or not isinstance(raw.index, pd.DatetimeIndex):
        return None, "warmup"
    d = compute_indicators(raw)
    ts = d.index[-1]
    if ts.time() < MORNING.or_end or ts.time() > MORNING.window_end:
        return None, "outside_morning_window"
    today = d[d.index.date == ts.date()]
    orb = today[(today.index.time >= MORNING.session_start) & (today.index.time < MORNING.or_end)]
    if len(orb) < MORNING.orb_minutes // MORNING.candle_minutes:
        return None, "opening_range_incomplete"
    or_high, or_low = float(orb["high"].max()), float(orb["low"].min())
    or_close = float(orb["close"].iloc[-1])
    if or_close <= 0:
        return None, "invalid_opening_range"
    range_pct = (or_high - or_low) / or_close * 100
    if not MORNING.min_range_pct <= range_pct <= MORNING.max_range_pct:
        return None, "opening_range_size"
    r, prev = d.iloc[-1], d.iloc[-2]
    needed = ("vwap", "ema_f", "ema_s", "rsi", "adx", "atr", "rvol")
    if any(pd.isna(r[k]) or not np.isfinite(float(r[k])) for k in needed):
        return None, "indicator_warmup"
    if not np.isfinite(float(prev["adx"])):
        return None, "adx_warmup"
    if float(r["adx"]) < MORNING.adx_min or float(r["adx"]) < float(prev["adx"]):
        return None, "adx_not_rising"
    if float(r["rvol"]) < MORNING.rvol_min:
        return None, "relative_volume"
    close, atr = float(r["close"]), float(r["atr"])
    if atr <= 0 or close <= 0:
        return None, "invalid_atr"
    side = 0
    if (close > or_high and close > float(r["vwap"]) and float(r["ema_f"]) > float(r["ema_s"])
            and close > float(r["ema_s"]) and MORNING.rsi_long[0] <= float(r["rsi"]) <= MORNING.rsi_long[1]
            and close - or_high <= MORNING.max_extension_atr * atr):
        side = 1
    elif (close < or_low and close < float(r["vwap"]) and float(r["ema_f"]) < float(r["ema_s"])
            and close < float(r["ema_s"]) and MORNING.rsi_short[0] <= float(r["rsi"]) <= MORNING.rsi_short[1]
            and or_low - close <= MORNING.max_extension_atr * atr):
        side = -1
    if not side:
        return None, "breakout_conditions"
    entry, midpoint = close, (or_high + or_low) / 2.0
    sl = max(midpoint, entry - MORNING.sl_atr_mult * atr) if side > 0 else min(midpoint, entry + MORNING.sl_atr_mult * atr)
    tick = getattr(info, "tick", 0.05) or 0.05
    entry, sl = round_tick(entry, tick), round_tick(sl, tick)
    risk = abs(entry - sl)
    if not np.isfinite(risk) or risk <= 0:
        return None, "invalid_stop"
    target = round_tick(entry + side * MORNING.rr * risk, tick)
    sig = Signal(
        module="morning", symbol=info.symbol, side="LONG" if side > 0 else "SHORT",
        bar_ts=ts, entry=entry, sl=sl, tp1=target, tp2=target, atr=atr,
        score=8, trigger="opening_range_breakout",
        reasons=["15m opening-range breakout", "VWAP + EMA9/21 aligned",
                 f"RSI {float(r['rsi']):.1f}", f"ADX {float(r['adx']):.1f} rising",
                 f"same-slot relative volume {float(r['rvol']):.2f}x",
                 f"2R target · OR {or_low:.2f}-{or_high:.2f}"],
        info=info,
    )
    sig.indicator_snapshot = {
        "strategy": "morning_trend_breakout", "or_high": or_high, "or_low": or_low,
        "rsi": float(r["rsi"]), "adx": float(r["adx"]), "rvol": float(r["rvol"]),
        "atr": atr, "ema9": float(r["ema_f"]), "ema21": float(r["ema_s"]),
        "vwap": float(r["vwap"]), "range_pct": range_pct,
    }
    return sig, ""
