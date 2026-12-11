"""Deterministic tick replay using the exact live strategy and exit modules.

Input ticks must be genuine, ordered exchange-time observations. The caller
supplies a context_factory that builds StrategyContext from the replayed tick,
the same completed candles, and preloaded historical warm-up data. This keeps
strategy rules shared between live and replay without fabricating history.
"""
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import datetime, time, timedelta, timezone
import csv
import math
import json
from pathlib import Path
from typing import Callable, Iterable, Optional

from ..config import IST
from .candles import CandleBuilder
from .context import ContextFactory
from .config import FOUR_ENGINE_CONFIG
from .evaluator import FourEngineEvaluator
from .exits import ExitManager, create_active_signal
from .models import ActiveSignal, StrategyContext, Tick
from .risk import RiskBook
from .storage import MemoryFourEngineStateStore
from .warmup import warmup_from_frame


@dataclass
class ReplayTrade:
    signal_id: str
    engine: str
    symbol: str
    side: str
    instrument_type: str
    entry_time: datetime
    entry_price: float
    initial_stop: float
    atr_at_entry: float
    exit_time: Optional[datetime] = None
    exit_price: Optional[float] = None
    exit_reason: str = "OPEN"
    marked_to_market: bool = False
    gross_points: float = 0.0
    cost_points: float = 0.0
    net_points: float = 0.0
    r_multiple: float = 0.0
    legs: list[dict] = field(default_factory=list)


@dataclass
class ReplayResult:
    trades: list[ReplayTrade]
    skipped: dict
    metadata: dict

    def report(self) -> list[dict]:
        groups = defaultdict(list)
        for trade in self.trades:
            groups[(trade.engine, trade.symbol, trade.side)].append(trade)
        rows = []
        for (engine, symbol, side), trades in sorted(groups.items()):
            values = [t.r_multiple for t in trades]
            closed_values = [t.r_multiple for t in trades if not t.marked_to_market]
            wins = [v for v in closed_values if v > 0]
            losses = [v for v in closed_values if v < 0]
            gross_profit = sum(wins)
            gross_loss = abs(sum(losses))
            equity = peak = max_drawdown = 0.0
            for value in values:
                equity += value
                peak = max(peak, equity)
                max_drawdown = max(max_drawdown, peak - equity)
            rows.append({
                "engine": engine,
                "symbol": symbol,
                "side": side,
                "instrument_type": trades[0].instrument_type,
                "trades": len(trades),
                "marked_to_market_trades": sum(1 for t in trades if t.marked_to_market),
                "closed_trades": sum(1 for t in trades if not t.marked_to_market),
                "win_rate_pct": (round(100.0 * len(wins) / len(closed_values), 2)
                                  if closed_values else None),
                "profit_factor": (round(gross_profit / gross_loss, 4)
                                  if gross_loss > 0 else (None if not wins else "inf")),
                "average_r_including_marks": round(sum(values) / len(values), 4),
                "average_closed_r": (round(sum(closed_values) / len(closed_values), 4)
                                     if closed_values else None),
                "max_drawdown_r_including_marks": round(max_drawdown, 4),
                "net_points_including_marks": round(sum(t.net_points for t in trades), 4),
                "closed_net_points": round(sum(t.net_points for t in trades if not t.marked_to_market), 4),
            })
        return rows

    def engine_report(self) -> list[dict]:
        """Aggregate performance by engine, CALL/PUT side and instrument type."""
        groups = defaultdict(list)
        for trade in self.trades:
            groups[(trade.engine, trade.side, trade.instrument_type)].append(trade)
        rows = []
        for (engine, side, instrument_type), trades in sorted(groups.items()):
            values = [trade.r_multiple for trade in trades]
            closed_values = [trade.r_multiple for trade in trades if not trade.marked_to_market]
            wins = [value for value in closed_values if value > 0]
            losses = [value for value in closed_values if value < 0]
            gross_profit, gross_loss = sum(wins), abs(sum(losses))
            equity = peak = drawdown = 0.0
            for value in values:
                equity += value
                peak = max(peak, equity)
                drawdown = max(drawdown, peak - equity)
            rows.append({
                "engine": engine,
                "side": side,
                "instrument_type": instrument_type,
                "symbols": len({trade.symbol for trade in trades}),
                "trades": len(trades),
                "marked_to_market_trades": sum(1 for t in trades if t.marked_to_market),
                "closed_trades": sum(1 for t in trades if not t.marked_to_market),
                "win_rate_pct": (round(100.0 * len(wins) / len(closed_values), 2)
                                  if closed_values else None),
                "profit_factor": (round(gross_profit / gross_loss, 4)
                                  if gross_loss > 0 else (None if not wins else "inf")),
                "average_r_including_marks": round(sum(values) / len(values), 4),
                "average_closed_r": (round(sum(closed_values) / len(closed_values), 4)
                                     if closed_values else None),
                "max_drawdown_r_including_marks": round(drawdown, 4),
                "net_points_including_marks": round(sum(trade.net_points for trade in trades), 4),
                "closed_net_points": round(sum(trade.net_points for trade in trades if not trade.marked_to_market), 4),
            })
        return rows

    def write_engine_report_csv(self, path):
        """Write engine/side aggregate metrics as CSV."""
        columns = [
            "engine", "side", "instrument_type", "symbols", "trades",
            "marked_to_market_trades", "closed_trades", "win_rate_pct", "profit_factor",
            "average_r_including_marks", "average_closed_r",
            "max_drawdown_r_including_marks", "net_points_including_marks", "closed_net_points",
        ]
        with Path(path).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(self.engine_report())

    def write_trades_csv(self, path):
        """Write a flat, auditable trade/exit-leg CSV."""
        columns = [
            "signal_id", "engine", "symbol", "side", "instrument_type",
            "entry_time", "entry_price", "initial_stop", "atr_at_entry",
            "exit_time", "exit_price", "exit_reason", "marked_to_market", "gross_points",
            "cost_points", "net_points", "r_multiple", "legs",
        ]
        with Path(path).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            for trade in self.trades:
                row = asdict(trade)
                for key in ("entry_time", "exit_time"):
                    row[key] = row[key].isoformat() if row[key] else ""
                row["legs"] = json.dumps(row["legs"], separators=(",", ":"))
                writer.writerow(row)

    def write_report_csv(self, path):
        """Write grouped engine/symbol/side metrics as CSV."""
        rows = self.report()
        columns = [
            "engine", "symbol", "side", "instrument_type", "trades",
            "marked_to_market_trades", "closed_trades",
            "win_rate_pct", "profit_factor", "average_r_including_marks",
            "average_closed_r", "max_drawdown_r_including_marks",
            "net_points_including_marks", "closed_net_points",
        ]
        with Path(path).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)


class ReplayContextBuilder:
    """Build live-equivalent StrategyContext objects from a historical tick tape.

    Pass the existing resolved universe and per-instrument WarmupResult objects.
    Incomplete warm-ups are deliberately not made tradable. A tick tape that
    begins mid-candle marks that first bucket incomplete, matching the live
    runner's startup safety rule.
    """

    def __init__(self, universe, warmups, trading_day_check=None, warmup_provider=None):
        self.universe = universe
        self.warmups = warmups
        self.calendar_verified = trading_day_check is not None
        self.warmup_provider = warmup_provider
        self._active_session_date = None
        self._session_warmup_ready = False
        self.builders = {}
        self.info_by_key = {info.key: info for info in universe.normal}
        self.info_by_symbol = {info.symbol: info for info in universe.normal}
        for info in universe.normal:
            builder = CandleBuilder(info.key, trading_day_check)
            warmup = warmups.get(info.key)
            if warmup is not None and warmup.ready:
                builder.closed = {
                    candle.start: candle for candle in warmup.history
                    if candle.complete
                }
            self.builders[info.key] = builder
        self.contexts = ContextFactory(universe, warmups, self.builders)
        self.skipped = defaultdict(int)

    @classmethod
    def from_frames(cls, universe, frames_by_key, trading_day_check=None):
        """Create a date-aware builder from full historical OHLCV frames.

        Each session's warm-up is rebuilt using only rows strictly before that
        session. The caller must supply authentic broker historical candles.
        """
        calendar = trading_day_check or (lambda day: day.weekday() < 5)

        def provider(info, session_date):
            frame = frames_by_key.get(info.key)
            if frame is None:
                from .warmup import WarmupResult
                return WarmupResult(info.key, False, [], None, {}, 0,
                                    "historical_frame_missing")
            boundary = datetime.combine(session_date, time.min, tzinfo=IST)
            warmup = warmup_from_frame(info.key, frame, boundary, calendar)
            cutoff = session_date - timedelta(days=45)
            warmup.history = [c for c in warmup.history if c.start.date() >= cutoff]
            warmup.same_slot_volume = {
                slot: {day: volume for day, volume in values.items() if day >= cutoff}
                for slot, values in warmup.same_slot_volume.items()
            }
            return warmup

        return cls(universe, {}, trading_day_check, warmup_provider=provider)

    def _prepare_session(self, session_date):
        if self._active_session_date == session_date:
            return self._session_warmup_ready
        if self.warmup_provider is None:
            if self._active_session_date is None:
                self._active_session_date = session_date
                self._session_warmup_ready = True
                return True
            self.skipped["static_warmup_not_rolled_forward"] += 1
            self._active_session_date = session_date
            self._session_warmup_ready = False
            return False

        cutoff = session_date - timedelta(days=45)
        for info in self.universe.normal:
            warmup = self.warmup_provider(info, session_date)
            self.warmups[info.key] = warmup
            builder = self.builders[info.key]
            builder.closed = {
                start: candle for start, candle in builder.closed.items()
                if start.date() >= cutoff
            }
            if warmup is not None and warmup.ready:
                builder.closed.update({
                    candle.start: candle for candle in warmup.history
                    if candle.complete
                })
        self._active_session_date = session_date
        self._session_warmup_ready = True
        return True

    def accepts_tick(self, tick: Tick) -> bool:
        builder = self.builders.get(tick.instrument_key)
        if builder is None:
            return False
        stamp = tick.exchange_time.astimezone(IST)
        return (
            builder.trading_day_check(stamp.date())
            and FOUR_ENGINE_CONFIG.session_start <= stamp.time() < FOUR_ENGINE_CONFIG.session_end
        )

    def symbol_for_tick(self, tick: Tick) -> Optional[str]:
        info = self.info_by_key.get(tick.instrument_key)
        return info.symbol if info is not None else None

    def __call__(self, tick: Tick) -> Optional[StrategyContext]:
        info = self.info_by_key.get(tick.instrument_key)
        builder = self.builders.get(tick.instrument_key)
        if info is None or builder is None:
            self.skipped["instrument_not_in_replay_universe"] += 1
            return None

        exchange_time = tick.exchange_time.astimezone(IST)
        session_date = exchange_time.date()
        session_warmup_ready = self._prepare_session(session_date)
        bucket = builder._bucket(exchange_time)
        if builder.session_date != session_date:
            builder.current = None
            builder.session_date = session_date
            builder.last_cumulative_volume = None
            builder.last_exchange_ts_ms = 0
            if exchange_time > bucket:
                builder.mark_feed_gap("replay_started_mid_candle")
        elif builder.current_candle() is None and tick.exchange_time > bucket:
            builder.mark_feed_gap("replay_started_mid_candle")

        builder.on_tick(tick)
        if builder.last_exchange_ts_ms != tick.exchange_ts_ms:
            self.skipped["tick_rejected_by_candle_builder"] += 1
            return None
        if builder.current_candle() is None:
            self.skipped["current_candle_unavailable"] += 1
            return None
        if not session_warmup_ready:
            return None

        # Stock relative strength and market regime use the NIFTY future.
        # Do not reuse an old NIFTY observation when the replay tape has gone
        # stale for that reference instrument.
        if not info.is_index:
            nifty = self.info_by_symbol.get("NIFTY")
            nifty_builder = self.builders.get(nifty.key) if nifty else None
            nifty_current = nifty_builder.current_candle() if nifty_builder else None
            if nifty_current is None:
                self.skipped["nifty_reference_missing"] += 1
                return None
            age = (tick.exchange_ts_ms - nifty_current.last_exchange_ts_ms) / 1000.0
            if age < 0 or age > 5.0:
                self.skipped["nifty_reference_stale"] += 1
                return None

        all_contexts = self.contexts.build_all(exchange_time)
        context = all_contexts.get(info.symbol)
        if context is None:
            self.skipped["strategy_context_unavailable"] += 1
        return context

    def diagnostics(self):
        return {
            "configured_instruments": len(self.builders),
            "warmup_mode": "date_aware_provider" if self.warmup_provider else "single_session_static",
            "calendar_validation": (
                "exchange_calendar_supplied" if self.calendar_verified
                else "weekday_only_fallback_not_holiday_complete"
            ),
            "active_session_date": self._active_session_date.isoformat() if self._active_session_date else None,
            "warmup_ready": sum(
                1 for key in self.builders
                if self.warmups.get(key) is not None and self.warmups[key].ready
            ),
            "skipped": dict(self.skipped),
            "candle_builders": {
                key: builder.diagnostics() for key, builder in self.builders.items()
            },
        }


def chronological_session_split(ticks: Iterable[Tick],
                                out_of_sample_sessions: int = 1,
                                trading_day_check=None):
    """Split complete sessions chronologically; never shuffle across dates."""
    ordered = list(ticks)
    if any(not isinstance(tick, Tick) for tick in ordered):
        raise ValueError("out-of-sample split accepts Tick records only")
    previous_by_instrument = {}
    for tick in ordered:
        if tick.exchange_time.tzinfo is None or tick.exchange_time.utcoffset() is None:
            raise ValueError("tick exchange_time must be timezone-aware")
        if tick.exchange_ts_ms <= 0 or not math.isfinite(float(tick.ltp)) or tick.ltp <= 0:
            raise ValueError("tick price and exchange timestamp must be valid")
        if abs(tick.exchange_time.timestamp() * 1000 - tick.exchange_ts_ms) > 1000:
            raise ValueError("tick exchange_time and exchange_ts_ms disagree")
        previous = previous_by_instrument.get(tick.instrument_key)
        if previous is not None and tick.exchange_ts_ms <= previous:
            raise ValueError("duplicate or out-of-order tick for an instrument")
        previous_by_instrument[tick.instrument_key] = tick.exchange_ts_ms
    if any(ordered[i].exchange_ts_ms > ordered[i + 1].exchange_ts_ms
           for i in range(len(ordered) - 1)):
        raise ValueError("tick input must already be globally chronological")
    calendar = trading_day_check or (lambda day: day.weekday() < 5)
    sessions = sorted({
        tick.exchange_time.astimezone(IST).date() for tick in ordered
        if calendar(tick.exchange_time.astimezone(IST).date())
    })
    count = int(out_of_sample_sessions)
    if count < 1 or count >= len(sessions):
        raise ValueError("out_of_sample_sessions must leave at least one in-sample session")
    boundary = sessions[-count]
    in_sample = [tick for tick in ordered if tick.exchange_time.astimezone(IST).date() < boundary]
    out_sample = [tick for tick in ordered if tick.exchange_time.astimezone(IST).date() >= boundary]
    return in_sample, out_sample, {
        "in_sample_sessions": sum(1 for day in sessions if day < boundary),
        "out_of_sample_sessions": sum(1 for day in sessions if day >= boundary),
        "out_of_sample_start": boundary.isoformat(),
        "chronological": True,
        "thresholds_optimized_by_splitter": False,
        "calendar_validation": (
            "exchange_calendar_supplied" if trading_day_check is not None
            else "weekday_only_fallback_not_holiday_complete"
        ),
    }


class TickReplay:
    """Replay normalized exchange ticks through the live strategy modules.

    round_trip_cost_bps and round_trip_slippage_bps are transparent underlying-
    price proxies. They are not a broker contract-note tax calculator and do
    not model option-premium behaviour.
    """

    def __init__(self, context_factory: Callable[[Tick], Optional[StrategyContext]],
                 round_trip_cost_bps: float = 0.0,
                 round_trip_slippage_bps: float = 0.0,
                 source_label: str = "user_supplied_tick_file"):
        if round_trip_cost_bps < 0 or round_trip_slippage_bps < 0:
            raise ValueError("cost and slippage assumptions must be non-negative")
        self.context_factory = context_factory
        self.cost_bps = float(round_trip_cost_bps)
        self.slippage_bps = float(round_trip_slippage_bps)
        self.source_label = source_label
        self.store = MemoryFourEngineStateStore()
        self.risk = RiskBook(self.store)
        self.evaluator = FourEngineEvaluator(self.risk)
        self.exits = ExitManager()
        self.active: dict[str, tuple[ActiveSignal, ReplayTrade]] = {}
        self.trades: list[ReplayTrade] = []
        self.skipped = defaultdict(int)
        self.last_ts: dict[str, int] = {}
        self.last_global_ts = 0
        self.last_tick: dict[str, Tick] = {}
        self.last_price_by_symbol: dict[str, tuple[float, datetime]] = {}
        self.last_closed_bar: dict[str, datetime] = {}
        self._has_run = False

    def _close_leg(self, trade: ReplayTrade, price: float, fraction: float,
                   when: datetime, reason: str):
        direction = 1.0 if trade.side == "CALL" else -1.0
        trade.gross_points += (price - trade.entry_price) * direction * fraction
        trade.legs.append({
            "time": when.isoformat(), "price": float(price),
            "fraction": float(fraction), "reason": reason,
        })
        trade.exit_time = when
        trade.exit_price = float(price)
        trade.exit_reason = reason

    def _finish(self, symbol: str, active: ActiveSignal, trade: ReplayTrade,
                when: datetime, reason: str, price: float):
        remaining = float(active.quantity_remaining_fraction)
        if remaining > 0:
            self._close_leg(trade, price, remaining, when, reason)
            active.quantity_remaining_fraction = 0.0
        trade.marked_to_market = reason == "END_OF_DATA_MARK"
        trade.cost_points = trade.entry_price * (
            self.cost_bps + self.slippage_bps
        ) / 10_000.0
        trade.net_points = trade.gross_points - trade.cost_points
        initial_risk = abs(trade.entry_price - trade.initial_stop)
        trade.r_multiple = trade.net_points / initial_risk if initial_risk > 0 else 0.0
        self.risk.record_exit(symbol, trade.side, when, reason)
        self.active.pop(symbol, None)
        self.trades.append(trade)

    def _handle_exit_events(self, symbol, active, trade, events, when):
        for event in events:
            self._close_leg(trade, event.price, event.fraction, when, event.reason)
            if event.final:
                active.quantity_remaining_fraction = 0.0
                self._finish(symbol, active, trade, when, event.reason, event.price)
                return True
        return False

    def run(self, ticks: Iterable[Tick]) -> ReplayResult:
        if self._has_run:
            raise RuntimeError("TickReplay instances are single-use; create a new replay for each split")
        self._has_run = True
        accepted = 0
        for tick in ticks:
            if not isinstance(tick, Tick):
                self.skipped["invalid_tick_record"] += 1
                continue
            previous = self.last_ts.get(tick.instrument_key, 0)
            if tick.exchange_ts_ms < self.last_global_ts:
                self.skipped["globally_out_of_order_tick"] += 1
                continue
            if tick.exchange_ts_ms <= previous:
                self.skipped["duplicate_or_out_of_order_tick"] += 1
                continue
            if (not math.isfinite(float(tick.ltp)) or tick.ltp <= 0
                    or tick.exchange_ts_ms <= 0):
                self.skipped["invalid_price_or_timestamp"] += 1
                continue
            if tick.exchange_time.tzinfo is None or tick.exchange_time.utcoffset() is None:
                self.skipped["naive_exchange_timestamp"] += 1
                continue
            if abs(tick.exchange_time.timestamp() * 1000 - tick.exchange_ts_ms) > 1000:
                self.skipped["timestamp_datetime_mismatch"] += 1
                continue
            accepts_tick = getattr(self.context_factory, "accepts_tick", None)
            if callable(accepts_tick) and not accepts_tick(tick):
                self.skipped["tick_outside_trading_session"] += 1
                continue
            self.last_ts[tick.instrument_key] = tick.exchange_ts_ms
            self.last_global_ts = max(self.last_global_ts, tick.exchange_ts_ms)
            self.last_tick[tick.instrument_key] = tick
            accepted += 1

            # Resolve the instrument independently from indicator readiness.
            # Active stop/target tracking must continue even when a stock's NIFTY
            # reference or its entry warm-up context is unavailable.
            context = self.context_factory(tick)
            symbol = context.symbol if context is not None else None
            if symbol is None:
                resolver = getattr(self.context_factory, "symbol_for_tick", None)
                symbol = resolver(tick) if callable(resolver) else None
            if symbol is None:
                self.skipped["context_unavailable"] += 1
                continue

            self.last_price_by_symbol[symbol] = (tick.ltp, tick.exchange_time.astimezone(IST))
            active_pair = self.active.get(symbol)
            if active_pair is not None:
                active, trade = active_pair
                active.metadata["last_price"] = tick.ltp
                # Match the live runner: process a newly completed 5m bar
                # before evaluating the current tick's price-based exits.
                if context is not None:
                    closed = context.closed_today[-1] if context.closed_today else None
                    if closed is not None and closed.start != self.last_closed_bar.get(symbol):
                        self.last_closed_bar[symbol] = closed.start
                        event = self.exits.on_bar_close(
                            active, closed.close, context.snapshot.vwap,
                            tick.exchange_time.astimezone(IST)
                        )
                        if event is not None:
                            self._handle_exit_events(
                                symbol, active, trade, [event],
                                tick.exchange_time.astimezone(IST)
                            )
                            if symbol not in self.active:
                                continue
                events = self.exits.on_tick(
                    active, tick.ltp, tick.exchange_time.astimezone(IST)
                )
                self._handle_exit_events(
                    symbol, active, trade, events, tick.exchange_time.astimezone(IST)
                )
                continue

            if context is None:
                self.skipped["context_unavailable"] += 1
                continue

            # An archived exchange tick is its own replay-time observation;
            # wall-clock quote age is not applicable to historical replay.
            setup = self.evaluator.evaluate(
                context, 0.0, now_monotonic=tick.exchange_ts_ms / 1000.0
            )
            if setup is None:
                continue
            signal_id = "|".join((
                tick.exchange_time.astimezone(IST).date().isoformat(), setup.engine,
                setup.symbol, setup.side, str(tick.exchange_ts_ms),
            ))
            active = create_active_signal(signal_id, setup, context.snapshot.atr)
            trade = ReplayTrade(
                signal_id=signal_id, engine=setup.engine, symbol=setup.symbol,
                side=setup.side,
                instrument_type="INDEX" if context.is_index else "STOCK",
                entry_time=tick.exchange_time.astimezone(IST),
                entry_price=setup.trigger_price, initial_stop=setup.stop_price,
                atr_at_entry=context.snapshot.atr,
            )
            if not self.risk.record_open(setup, signal_id, tick.exchange_time.astimezone(IST), asdict(active)):
                self.skipped["risk_book_rejected"] += 1
                continue
            self.active[symbol] = (active, trade)
            self.last_closed_bar[symbol] = (
                context.closed_today[-1].start if context.closed_today else None
            )

        # Close any residual open trades at their last observed underlying mark;
        # these are explicitly end-of-data marks, not inferred target/stop fills.
        for symbol, (active, trade) in list(self.active.items()):
            price, when = self.last_price_by_symbol.get(
                symbol, (float(active.metadata.get("last_price", active.best_price)),
                         trade.entry_time)
            )
            self._finish(symbol, active, trade, when, "END_OF_DATA_MARK", price)

        return ReplayResult(
            trades=self.trades,
            skipped=dict(self.skipped),
            metadata={
                "source": self.source_label,
                "accepted_ticks": accepted,
                "round_trip_cost_bps": self.cost_bps,
                "round_trip_slippage_bps": self.slippage_bps,
                "price_basis": "underlying_only",
                "option_premium_behaviour_included": False,
                "strategy_code": "shared_live_four_engine_modules",
                "tick_completeness": "only as complete as the supplied source",
                "calendar_validation": (
                    self.context_factory.diagnostics().get("calendar_validation")
                    if callable(getattr(self.context_factory, "diagnostics", None))
                    else "not_reported_by_context_factory"
                ),
            },
        )


def load_tick_csv(path: str | Path) -> list[Tick]:
    """Load normalized CSV columns: instrument_key, exchange_ts_ms, ltp,
    optional cumulative_volume. Timestamps are exchange epoch milliseconds.
    """
    result = []
    with Path(path).open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        required = {"instrument_key", "exchange_ts_ms", "ltp"}
        if not required.issubset(set(reader.fieldnames or [])):
            raise ValueError(f"tick CSV requires columns: {sorted(required)}")
        for row in reader:
            stamp_ms = int(row["exchange_ts_ms"])
            stamp = datetime.fromtimestamp(stamp_ms / 1000.0, tz=timezone.utc).astimezone(IST)
            volume = row.get("cumulative_volume")
            result.append(Tick(
                instrument_key=row["instrument_key"],
                exchange_time=stamp,
                exchange_ts_ms=stamp_ms,
                ltp=float(row["ltp"]),
                cumulative_volume=int(volume) if volume not in (None, "") else None,
            ))
    return result


def conservative_bar_exit(side: str, stop: float, target: float,
                          bar_low: float, bar_high: float) -> Optional[str]:
    """Resolve ambiguous OHLC bars conservatively: stop wins if both are touched."""
    side = side.upper()
    if side == "CALL":
        stop_hit, target_hit = bar_low <= stop, bar_high >= target
    elif side == "PUT":
        stop_hit, target_hit = bar_high >= stop, bar_low <= target
    else:
        raise ValueError("side must be CALL or PUT")
    if stop_hit:
        return "STOP_LOSS"
    if target_hit:
        return "TARGET_ONE"
    return None
