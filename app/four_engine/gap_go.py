"""Engine 4: opening Gap and Go."""
from .config import FOUR_ENGINE_CONFIG as C
from .filters import BOUNDARY_EPSILON, common_filter
from .models import EngineResult, StrategyContext, StrategySetup


def evaluate(ctx: StrategyContext, side: str) -> EngineResult:
    if not (C.gap_go_start <= ctx.now.time() <= C.gap_go_end):
        return EngineResult(rejection="outside_gap_go_window")
    first = ctx.first_candle
    if first is None or not first.complete:
        return EngineResult(rejection="first_five_minute_candle_unavailable")
    previous_close = ctx.previous_levels.previous_close
    if previous_close <= 0:
        return EngineResult(rejection="previous_close_invalid")
    gap_pct = (ctx.day_open - previous_close) / previous_close * 100.0
    gap_range = C.index_gap_pct if ctx.is_index else C.stock_gap_pct
    low_gap, high_gap = gap_range
    gap_size = abs(gap_pct)
    boundary_epsilon = 1e-9
    if (gap_size < low_gap - boundary_epsilon
            or gap_size > high_gap + boundary_epsilon):
        return EngineResult(rejection="gap_outside_allowed_range")

    gate = common_filter(ctx, side, "gap_go")
    if gate.rejection:
        return gate
    atr = ctx.snapshot.atr
    if side == "CALL":
        if gap_pct <= 0:
            return EngineResult(rejection="not_gap_up")
        if first.close <= first.open:
            return EngineResult(rejection="first_candle_not_green")
        if ctx.day_low <= previous_close:
            return EngineResult(rejection="price_did_not_stay_above_previous_close")
        extension = ctx.price - first.high
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_above_first_high_buffer")
        if extension > C.orb_call_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="gap_go_call_chase_limit")
        stop = ctx.price - C.call_exit[0] * atr
        ref = first.high
    else:
        if gap_pct >= 0:
            return EngineResult(rejection="not_gap_down")
        if first.close >= first.open:
            return EngineResult(rejection="first_candle_not_red")
        if ctx.day_high >= previous_close:
            return EngineResult(rejection="price_did_not_stay_below_previous_close")
        extension = first.low - ctx.price
        if extension < C.orb_break_min_atr * atr - BOUNDARY_EPSILON:
            return EngineResult(rejection="not_below_first_low_buffer")
        if extension > C.orb_put_max_extension_atr * atr + BOUNDARY_EPSILON:
            return EngineResult(rejection="gap_go_put_chase_limit")
        stop = ctx.price + C.put_exit[0] * atr
        ref = first.low

    return EngineResult(setup=StrategySetup(
        "gap_go", ctx.symbol, side, ctx.price, stop, ref, ctx.now,
        ["gap_and_go", "common_filters_passed"], {"gap_pct": gap_pct},
    ))
