"""Typed market-data and strategy records for the four-engine package."""
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


@dataclass(frozen=True)
class Tick:
    instrument_key: str
    exchange_time: datetime
    exchange_ts_ms: int
    ltp: float
    cumulative_volume: Optional[int] = None
    oi: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    bid_qty: Optional[int] = None
    ask_qty: Optional[int] = None
    received_at: Optional[datetime] = None


@dataclass
class Candle:
    instrument_key: str
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    complete: bool = False
    incomplete_reason: Optional[str] = None
    tick_count: int = 0
    last_exchange_ts_ms: int = 0
    cumulative_volume: Optional[int] = None

    def as_dict(self) -> dict:
        return {
            "instrument_key": self.instrument_key, "timestamp": self.start,
            "open": self.open, "high": self.high, "low": self.low,
            "close": self.close, "volume": self.volume, "complete": self.complete,
            "incomplete_reason": self.incomplete_reason, "tick_count": self.tick_count,
        }


@dataclass(frozen=True)
class DailyLevels:
    previous_day: object
    previous_high: float
    previous_low: float
    previous_close: float


@dataclass(frozen=True)
class IndicatorSnapshot:
    timestamp: datetime
    price: float
    vwap: float
    atr: float
    rvol: float
    pdh: float
    pdl: float
    previous_close: float
    vwap_slope: Optional[float]
    atr_ready: bool
    rvol_ready: bool
    source_complete: bool


@dataclass
class StrategyContext:
    symbol: str
    instrument_key: str
    is_index: bool
    now: datetime
    price: float
    current_open: float
    current_high: float
    current_low: float
    current_volume: float
    elapsed_seconds: float
    snapshot: IndicatorSnapshot
    closed_today: list[Candle]
    history: list[Candle]
    day_open: float
    day_high: float
    day_low: float
    nifty_vwap: Optional[float]
    nifty_future_price: Optional[float]
    relative_strength_pct: Optional[float]
    previous_levels: DailyLevels
    first_candle: Optional[Candle] = None


@dataclass
class StrategySetup:
    engine: str
    symbol: str
    side: str
    trigger_price: float
    stop_price: float
    reference_level: Optional[float]
    created_at: datetime
    reasons: list[str] = field(default_factory=list)
    metadata: dict = field(default_factory=dict)


@dataclass
class EngineResult:
    setup: Optional[StrategySetup] = None
    rejection: Optional[str] = None


@dataclass
class ActiveSignal:
    signal_id: str
    engine: str
    symbol: str
    side: str
    entry: float
    stop: float
    target_one: float
    atr_at_entry: float
    entry_time: datetime
    best_price: float
    bars_held: int = 0
    target_one_hit: bool = False
    quantity_remaining_fraction: float = 1.0
    status: str = "OPEN"
    metadata: dict = field(default_factory=dict)
