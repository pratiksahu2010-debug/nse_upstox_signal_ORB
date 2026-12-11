"""Shared CALL/PUT gates from the four-engine master prompt."""
from .config import FOUR_ENGINE_CONFIG as C
from .models import EngineResult, StrategyContext

BOUNDARY_EPSILON = 1e-9


def common_filter(ctx: StrategyContext, side: str, engine: str) -> EngineResult:
    side = side.upper()
    if side not in {"CALL", "PUT"}:
        return EngineResult(rejection="invalid_direction")
    snap = ctx.snapshot
    if not snap.source_complete:
        return EngineResult(rejection="candle_incomplete_after_feed_gap")
    if not snap.atr_ready or snap.atr <= 0:
        return EngineResult(rejection="atr_not_warmed")
    if not snap.rvol_ready:
        return EngineResult(rejection="ten_session_same_slot_volume_missing")
    if side == "CALL" and ctx.price <= snap.vwap:
        return EngineResult(rejection="price_not_above_vwap")
    if side == "PUT" and ctx.price >= snap.vwap:
        return EngineResult(rejection="price_not_below_vwap")

    rvol_floor = (C.index_rvol_min if ctx.is_index else C.stock_rvol_min)[
        0 if side == "CALL" else 1
    ]
    if snap.rvol < rvol_floor - BOUNDARY_EPSILON:
        return EngineResult(rejection="rvol_below_minimum")

    if engine in {"orb", "pdh_pdl", "gap_go"}:
        thrust = ctx.price - ctx.current_open
        required = C.thrust_atr[0 if side == "CALL" else 1] * snap.atr
        if side == "CALL" and thrust < required - BOUNDARY_EPSILON:
            return EngineResult(rejection="thrust_from_open_below_minimum")
        if side == "PUT" and thrust > -required + BOUNDARY_EPSILON:
            return EngineResult(rejection="thrust_from_open_below_minimum")

    if engine in {"orb", "pdh_pdl", "vwap_pullback"}:
        distance = abs(ctx.price - snap.vwap) / snap.atr
        limit = C.max_vwap_distance_atr[0 if side == "CALL" else 1]
        if distance > limit + BOUNDARY_EPSILON:
            return EngineResult(rejection="too_far_from_vwap")

    if engine in {"orb", "pdh_pdl"} and len(ctx.closed_today) >= C.vwap_slope_lookback:
        slope = snap.vwap_slope
        if slope is None:
            return EngineResult(rejection="vwap_slope_unavailable")
        if side == "CALL" and slope <= 0:
            return EngineResult(rejection="vwap_not_rising")
        if side == "PUT" and slope >= 0:
            return EngineResult(rejection="vwap_not_falling")

    if not ctx.is_index:
        rs_floor = C.stock_relative_strength_min[0 if side == "CALL" else 1]
        if ctx.relative_strength_pct is None:
            return EngineResult(rejection="relative_strength_unavailable")
        if side == "CALL" and ctx.relative_strength_pct < rs_floor - BOUNDARY_EPSILON:
            return EngineResult(rejection="stock_relative_strength_too_weak")
        if side == "PUT" and ctx.relative_strength_pct > rs_floor + BOUNDARY_EPSILON:
            return EngineResult(rejection="stock_relative_strength_too_strong")
        if ctx.nifty_vwap is None or ctx.nifty_future_price is None:
            return EngineResult(rejection="nifty_future_context_unavailable")
        if side == "CALL" and ctx.nifty_future_price <= ctx.nifty_vwap:
            return EngineResult(rejection="nifty_future_below_vwap")
        if side == "PUT" and ctx.nifty_future_price >= ctx.nifty_vwap:
            return EngineResult(rejection="nifty_future_above_vwap")

    return EngineResult()
