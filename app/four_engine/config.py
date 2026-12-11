"""Single source of truth for the four-engine strategy defaults.

All thresholds below are unvalidated starting values from the supplied master
prompt. PAPER_MODE is deliberately hard-enabled by default. Existing bot
environment variable names are not renamed or repurposed.
"""
import os
from dataclasses import dataclass
from datetime import time


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class FourEngineConfig:
    enabled: bool = _bool("FOUR_ENGINE_ENABLED", False)
    paper_mode: bool = _bool("PAPER_MODE", True)
    enable_gap_go: bool = _bool("FOUR_ENGINE_GAP_GO_ENABLED", True)
    enable_orb: bool = _bool("FOUR_ENGINE_ORB_ENABLED", True)
    enable_pdh_pdl: bool = _bool("FOUR_ENGINE_PDH_PDL_ENABLED", True)
    enable_vwap_pullback: bool = _bool("FOUR_ENGINE_VWAP_PULLBACK_ENABLED", True)
    poll_interval_seconds: float = 0.25
    max_quote_age_seconds: float = 5.0
    condition_persistence_seconds: float = 3.0
    candle_minutes: int = 5
    session_start: time = time(9, 15)
    session_end: time = time(15, 30)
    force_exit: time = time(15, 15)
    warmup_sessions: int = 11
    rvol_lookback_sessions: int = 10
    atr_period: int = 14

    index_rvol_min: tuple[float, float] = (1.5, 1.3)
    stock_rvol_min: tuple[float, float] = (1.8, 1.5)
    thrust_atr: tuple[float, float] = (0.6, 0.5)
    max_vwap_distance_atr: tuple[float, float] = (2.5, 3.0)
    stock_relative_strength_min: tuple[float, float] = (0.3, -0.3)
    vwap_slope_lookback: int = 3

    orb_start: time = time(9, 30)
    orb_end: time = time(10, 30)
    orb_minutes: int = 15
    vwap_pullback_start: time = time(10, 0)
    vwap_pullback_end: time = time(14, 30)
    pdh_pdl_start: time = time(9, 30)
    pdh_pdl_end: time = time(14, 45)
    gap_go_start: time = time(9, 20)
    gap_go_end: time = time(10, 0)

    orb_max_height_atr: float = 3.5
    orb_break_min_atr: float = 0.1
    orb_call_max_extension_atr: float = 0.5
    orb_put_max_extension_atr: float = 0.7
    breakout_room_atr: float = 0.5

    pullback_trend_atr: float = 1.5
    pullback_touch_atr: float = 0.3
    pullback_close_tolerance_atr: float = 0.2
    pullback_trigger_atr: float = 0.05
    pullback_rvol_min: float = 1.2
    pullback_stop_buffer_atr: float = 0.1
    pullback_max_stop_atr: float = 1.2

    stock_gap_pct: tuple[float, float] = (0.5, 3.0)
    index_gap_pct: tuple[float, float] = (0.3, 1.5)

    call_exit: tuple[float, float, float, int] = (1.0, 1.5, 1.0, 3)
    put_exit: tuple[float, float, float, int] = (1.0, 1.3, 0.8, 2)
    target_one_fraction: float = 0.5

    max_stop_losses_per_day: int = 4
    same_direction_cooldown_minutes: int = 30
    max_active_signals_per_symbol: int = 1
    option_index_max_spread_pct: float = 0.75
    option_stock_max_spread_pct: float = 1.5
    option_itm_steps: int = 1
    option_atm_allowed: bool = True

    engine_priority: tuple[str, ...] = (
        "gap_go", "orb", "pdh_pdl", "vwap_pullback"
    )


FOUR_ENGINE_CONFIG = FourEngineConfig()
