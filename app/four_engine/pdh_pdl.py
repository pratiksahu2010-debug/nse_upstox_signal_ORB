"""Engine 3: previous-day high/low breakout."""
from .config import FOUR_ENGINE_CONFIG as C
from .filters import BOUNDARY_EPSILON, common_filter
from .models import EngineResult, StrategyContext, StrategySetup


def evaluate(ctx: StrategyContext, side: str) -> EngineResult:
    if not (C.pdh_pdl_start <= ctx.now.time() <= C.pdh_pdl_end):
        return EngineResult(rejection="outside_pdh_pdl_window")
    if not ctx.closed_today:
        return EngineResult(rejection="no_completed_intraday_candle")
    last_close = ctx.closed_today[-1].close
    gate = common_filter(ctx, side, "pdh_pdl")
    if gate.rejection:
        return gate
    atr = ctx.snapshot.atr

    if side == "CALL":
        level = ctx.previous_levels.previous_high
        if ctx.day_open > level:
            return EngineResult(rejection="day_open_not_at_or_below_pdh")
        if last_close > level:
            return EngineResult(rejection="last_candle_already_above_pdh")
        extension = ctx.price - level
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_above_pdh_buffer")
        if extension > C.orb_call_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdh_call_chase_limit")
        stop = ctx.price - C.call_exit[0] * atr
    else:
        level = ctx.previous_levels.previous_low
        if ctx.day_open < level:
            return EngineResult(rejection="day_open_not_at_or_above_pdl")
        if last_close < level:
            return EngineResult(rejection="last_candle_already_below_pdl")
        extension = level - ctx.price
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_below_pdl_buffer")
        if extension > C.orb_put_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="pdl_put_chase_limit")
        stop = ctx.price + C.put_exit[0] * atr

    return EngineResult(setup=StrategySetup(
        "pdh_pdl", ctx.symbol, side, ctx.price, stop, level, ctx.now,
        ["previous_day_level_break", "common_filters_passed"],
    ))
