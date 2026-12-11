"""Option-A polling runner for the isolated four-engine signal system.

The runner never changes WebSocket implementation code. It reads the existing
Engine.market_stream latest-quote cache and uses Engine's existing stream-key
synchronizer for lazy option subscriptions.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timedelta
import logging
import threading
import time

from ..config import ENGINE, IST
from ..engine import latest_eligible_bar
from .candles import CandleBuilder
from .config import FOUR_ENGINE_CONFIG as C
from .context import ContextFactory
from .evaluator import FourEngineEvaluator
from .exits import ExitManager, create_active_signal
from .feed_adapter import LatestQuoteAdapter
from .models import ActiveSignal
from .notifier import AsyncNotifier
from .option_selector import (
    OptionSelector, fresh_index_spot_price, option_strike_reference,
)
from .risk import RiskBook
from .storage import FourEngineStateStore
from .warmup import warmup_from_frame

log = logging.getLogger("four_engine.runner")


class FourEngineRunner:
    def __init__(self, engine, trading_day_check=None, spot_price_provider=None):
        self.engine = engine
        self.spot_price_provider = spot_price_provider
        self._spot_missing_symbols = set()
        self.trading_day_check = trading_day_check
        self.state_store = FourEngineStateStore(engine.store)
        self.state_store.init()
        self.risk_book = RiskBook(self.state_store)
        self.evaluator = FourEngineEvaluator(self.risk_book)
        self.exit_manager = ExitManager()
        self.option_selector = OptionSelector(C.max_quote_age_seconds)
        self.notifier = AsyncNotifier(engine.notify, self.risk_book)
        self.builders = {}
        self.warmups = {}
        self.context_factory = None
        self.active = {}
        self.adapter = None
        self.universe = None
        self.stream = None
        self._stop = threading.Event()
        self._thread = None
        self._backfill_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="four-engine-backfill")
        self._backfill_pending = {}
        self._backfill_retry_at = {}
        self._was_connected = None
        self._bootstrapped = False
        self._last_error = ""
        self._polls = 0
        self._active_persisted_at = {}

    def start(self):
        if not C.enabled:
            log.info("four-engine runner disabled; set FOUR_ENGINE_ENABLED=1 to enable")
            return False
        if self._thread is not None and self._thread.is_alive():
            return True
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="four-engine-runner", daemon=True
        )
        self._thread.start()
        return True

    def stop(self):
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=30)
        self.notifier.stop(timeout=2)
        self._backfill_pool.shutdown(wait=False, cancel_futures=True)

    def _now(self):
        return datetime.now(IST)

    def _state_for(self, symbol):
        return (
            self.engine.states.get(("normal", symbol))
            or self.engine.states.get(("morning", symbol))
        )

    def _bootstrap(self, now):
        universe = self.engine.uni
        stream = self.engine.market_stream
        if universe is None or not getattr(universe, "ready", False) or stream is None:
            return False
        self.state_store.init()
        self.universe = universe
        self.stream = stream
        self.adapter = LatestQuoteAdapter(stream)
        self.builders = {}
        self.warmups = {}

        # Reuse the existing bot's prewarm cache wherever possible.
        try:
            if ("nse", now.date()) not in self.engine.prewarmed:
                self.engine.prewarm(now, "nse")
        except Exception:
            log.exception("four-engine prewarm could not reuse existing history cache")

        infos = list(universe.normal)
        states = {info.symbol: self._state_for(info.symbol) for info in infos}

        def warm_state(item):
            symbol, state = item
            if state is None:
                return
            if state.warm_day != now.date() or state.hist is None:
                try:
                    self.engine._warm(state, now, "normal")
                except Exception as exc:
                    log.warning("four-engine history warm-up skipped symbol=%s reason=%s",
                                symbol, type(exc).__name__)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(warm_state, states.items()))

        for info in infos:
            state = states.get(info.symbol)
            frame = getattr(state, "hist", None) if state else None
            warmup = warmup_from_frame(info.key, frame, now) if frame is not None else None
            if warmup is None:
                self.warmups[info.key] = None
            else:
                self.warmups[info.key] = warmup
            builder = CandleBuilder(info.key, self.trading_day_check)
            if frame is not None and len(frame):
                builder.seed_closed(frame, through=now)
            self.builders[info.key] = builder

        # If the service starts during market hours, restore completed intraday
        # candles from the existing REST method. The current partial bucket is
        # deliberately excluded and rebuilt from fresh stream observations.
        if now.time() >= C.session_start and now.time() < C.session_end:
            cutoff = latest_eligible_bar(now) + timedelta(minutes=C.candle_minutes)

            def fetch(info):
                try:
                    return info.key, self.engine.client.intraday(info.key)
                except Exception as exc:
                    log.warning("four-engine startup intraday backfill failed key=%s reason=%s",
                                info.key, type(exc).__name__)
                    return info.key, None

            with ThreadPoolExecutor(max_workers=8) as pool:
                for key, frame in pool.map(fetch, infos):
                    if frame is not None and key in self.builders:
                        self.builders[key].seed_closed(frame, through=cutoff)

        self.context_factory = ContextFactory(universe, self.warmups, self.builders)
        self._restore_active()
        self.notifier.start()
        self._bootstrapped = True
        self._was_connected = bool(stream.diagnostics().get("connected"))
        log.info("four-engine bootstrap complete configured=%d warmed=%d paper_mode=%s",
                 len(infos), sum(bool(w and w.ready) for w in self.warmups.values()), C.paper_mode)
        return True

    def _restore_active(self):
        self.active = {}
        for symbol, row in self.risk_book.active_signals().items():
            payload = row.get("payload") or {}
            if not payload:
                continue
            try:
                if isinstance(payload.get("entry_time"), str):
                    payload["entry_time"] = datetime.fromisoformat(payload["entry_time"])
                self.active[symbol] = ActiveSignal(**payload)
                self._active_persisted_at[symbol] = self._now()
                option_key = (self.active[symbol].metadata or {}).get("option_instrument_key")
                if option_key:
                    self._add_stream_keys([option_key])
            except Exception:
                log.exception("could not restore four-engine active signal symbol=%s", symbol)

    def _add_stream_keys(self, keys):
        changed = False
        current = set(getattr(self.engine, "_stream_keys", []) or [])
        for key in keys:
            if key and key not in current:
                self.engine._stream_keys.append(key)
                current.add(key)
                changed = True
        if changed:
            self.engine._stream_keys_dirty = True
            self.engine._sync_market_stream_keys()

    def _schedule_backfill(self, key, now):
        if key in self._backfill_pending:
            return
        retry_at = self._backfill_retry_at.get(key)
        if retry_at and now < retry_at:
            return
        self._backfill_retry_at[key] = now + timedelta(seconds=5)
        self._backfill_pending[key] = self._backfill_pool.submit(
            self.engine.client.intraday, key
        )

    def _drain_backfills(self, now):
        cutoff = latest_eligible_bar(now)
        for key, future in list(self._backfill_pending.items()):
            if not future.done():
                continue
            self._backfill_pending.pop(key, None)
            try:
                frame = future.result()
                if frame is not None and len(frame):
                    frame = frame.copy()
                    if getattr(frame.index, "tz", None) is None:
                        frame.index = frame.index.tz_localize(IST)
                    else:
                        frame.index = frame.index.tz_convert(IST)
                    eligible = frame[frame.index <= cutoff]
                    self.builders[key].backfill(eligible)
                    if not self.builders[key].incomplete_buckets:
                        self._backfill_retry_at.pop(key, None)
            except Exception as exc:
                log.warning("four-engine REST backfill failed key=%s reason=%s",
                            key, type(exc).__name__)

    def _queue_incomplete(self, now):
        for key, builder in self.builders.items():
            if builder.incomplete_buckets:
                self._schedule_backfill(key, now)

    def _signal_message(self, active, context):
        option = active.metadata.get("option") or {}
        expiry = option.get("expiry", "")
        return (
            f"<b>FOUR-ENGINE {active.engine.upper()}</b>\n"
            f"{active.symbol} · <b>{active.side}</b>\n"
            f"Option: {option.get('trading_symbol','')} · {option.get('strike','')} · {expiry}\n"
            f"Premium: {option.get('premium','')} · Spread: {option.get('spread_pct','')}%\n"
            f"Underlying entry: {active.entry:.2f} · SL: {active.stop:.2f} · T1: {active.target_one:.2f}\n"
            f"RVOL: {context.snapshot.rvol:.2f} · RS: "
            f"{context.relative_strength_pct if context.relative_strength_pct is not None else 'N/A'}%\n"
            f"Time: {context.now:%H:%M:%S} IST"
        )

    def _try_open(self, setup, context, now, last_tick_age_seconds):
        if getattr(self.engine, "paused", False):
            return
        info = next((item for item in self.universe.normal if item.symbol == setup.symbol), None)
        if info is None:
            return
        contracts = self.universe.options.get(info.underlying or info.symbol, [])
        spot_price = None
        spot_reason = None
        if info.is_index:
            if self.spot_price_provider is None:
                spot_reason = "index_spot_provider_unconfigured"
            else:
                try:
                    raw_spot = self.spot_price_provider(info.symbol, now)
                    spot_price, spot_reason = fresh_index_spot_price(
                        raw_spot, now.timestamp(), C.max_quote_age_seconds
                    )
                except Exception as exc:
                    spot_reason = f"index_spot_lookup_failed:{type(exc).__name__}"
        strike_reference = option_strike_reference(
            info.is_index, context.price, spot_price=spot_price
        )
        if strike_reference is None:
            if setup.symbol not in self._spot_missing_symbols:
                log.warning(
                    "four-engine option rejected symbol=%s rule=%s; "
                    "future price will not be substituted for spot strikes",
                    setup.symbol, spot_reason or "index_spot_price_unavailable",
                )
                self._spot_missing_symbols.add(setup.symbol)
            return
        self._spot_missing_symbols.discard(setup.symbol)
        candidates = self.option_selector._ordered_candidates(
            contracts, setup.side, strike_reference, now
        )
        if not candidates:
            log.info("four-engine option rejected symbol=%s rule=no_nearest_expiry_contract",
                     setup.symbol)
            return
        selection, reason = self.option_selector.select(
            contracts, setup.side, strike_reference, info.is_index,
            self.stream.quote, now_epoch=now.timestamp(), today=now,
        )
        if selection is None:
            self._add_stream_keys([row.key for row, _ in candidates])
            log.debug("four-engine option pending symbol=%s rule=%s", setup.symbol, reason)
            return
        if self.risk_book.can_open(setup, now, last_tick_age_seconds) is not None:
            return

        signal_id = "|".join((now.date().isoformat(), setup.engine, setup.symbol, setup.side))
        active = create_active_signal(signal_id, setup, context.snapshot.atr)
        active.metadata.update({
            "rvol": context.snapshot.rvol,
            "relative_strength_pct": context.relative_strength_pct,
            "option_instrument_key": selection.instrument_key,
            "option": {
                "trading_symbol": selection.trading_symbol,
                "option_type": selection.option_type,
                "strike": selection.strike,
                "expiry": selection.expiry.strftime("%d%b%y").upper(),
                "premium": selection.premium,
                "spread_pct": round(selection.spread_pct, 3),
                "selection": selection.selection,
            },
            "last_price": context.price,
        })
        payload = asdict(active)
        if not self.risk_book.record_open(setup, signal_id, now, payload):
            return
        self.active[setup.symbol] = active
        self._add_stream_keys([selection.instrument_key])
        self.notifier.enqueue(f"signal:{signal_id}", self._signal_message(active, context))

    def _exit_message(self, active, event):
        return (
            f"<b>FOUR-ENGINE {event.event}</b>\n"
            f"{active.symbol} · {active.side} · {event.reason}\n"
            f"Underlying price: {event.price:.2f} · Quantity fraction: {event.fraction:.0%}"
        )

    def _persist_active(self, active, now, force=False):
        last = self._active_persisted_at.get(active.symbol)
        if force or last is None or (now - last).total_seconds() >= 5.0:
            self.risk_book.update_active(active.symbol, asdict(active))
            self._active_persisted_at[active.symbol] = now

    def _handle_events(self, active, events, now):
        for event in events:
            if event.final:
                reason = "STOP_LOSS" if event.reason == "STOP_LOSS" else event.reason
                self.risk_book.record_exit(active.symbol, active.side, now, reason)
                self.active.pop(active.symbol, None)
                self._active_persisted_at.pop(active.symbol, None)
            else:
                self._persist_active(active, now, force=True)
            self.notifier.enqueue(
                f"exit:{active.signal_id}:{event.event}:{active.bars_held}",
                self._exit_message(active, event),
            )

    def poll_once(self, now=None, now_monotonic=None):
        if not self._bootstrapped:
            return 0
        now = now or self._now()
        self._polls += 1
        stream = self.engine.market_stream
        if stream is None:
            return 0
        connected = bool(stream.diagnostics().get("connected"))
        if self._was_connected is True and not connected:
            for builder in self.builders.values():
                builder.mark_feed_gap("websocket_disconnected")
        if self._was_connected is False and connected:
            for key in self.builders:
                self._schedule_backfill(key, now)
        self._was_connected = connected

        self._drain_backfills(now)
        keys = [item.key for item in self.universe.normal]
        quotes = self.adapter.snapshot(keys, now_epoch=now.timestamp())
        for key, tick in quotes.items():
            if not self.adapter.is_new_tick(tick):
                continue
            builder = self.builders[key]
            bucket = builder._bucket(tick.exchange_time)
            if builder.session_date != tick.exchange_time.date():
                # Discard the prior session's unfinished tail; it is not a
                # current-day candle. Start today's stream state explicitly.
                builder.current = None
                builder.session_date = tick.exchange_time.date()
                builder.last_cumulative_volume = None
                builder.last_exchange_ts_ms = 0
                if tick.exchange_time > bucket:
                    builder.mark_feed_gap("session_started_mid_candle")
            elif builder.current_candle() is None and tick.exchange_time > bucket:
                builder.mark_feed_gap("startup_mid_candle")
            completed = builder.on_tick(tick)
            if completed is not None:
                active = self.active.get(next(
                    (item.symbol for item in self.universe.normal if item.key == key), ""
                ))
                if active is not None:
                    from .indicators import session_vwap
                    vwap = session_vwap(builder.closed_candles()) or completed.close
                    event = self.exit_manager.on_bar_close(active, completed.close, vwap, now)
                    if event is not None:
                        self._handle_events(active, [event], now)
                    elif active.symbol in self.active:
                        self._persist_active(active, now, force=True)

        self._queue_incomplete(now)
        fresh_keys = set(quotes)
        # Exits are evaluated for every fresh underlying quote, even if an
        # indicator warm-up/context is unavailable for a new entry.
        info_by_key = {item.key: item for item in self.universe.normal}
        for key, tick in quotes.items():
            info = info_by_key.get(key)
            if info is None:
                continue
            active = self.active.get(info.symbol)
            if active is not None:
                active.metadata["last_price"] = tick.ltp
                self._handle_events(active, self.exit_manager.on_tick(active, tick.ltp, now), now)
                if info.symbol in self.active:
                    self._persist_active(active, now)

        contexts = self.context_factory.build_all(now, fresh_keys=fresh_keys)
        if getattr(self.engine, "paused", False):
            self.evaluator.persistence.clear()
        else:
            for symbol, context in contexts.items():
                info = next((item for item in self.universe.normal if item.symbol == symbol), None)
                if info is None or symbol in self.active:
                    continue
                tick = quotes.get(info.key)
                if tick is None:
                    continue
                age = max(0.0, now.timestamp() - tick.exchange_ts_ms / 1000.0)
                setup = self.evaluator.evaluate(context, age, now_monotonic)
                if setup is not None:
                    self._try_open(setup, context, now, age)

        # Force exits at 15:15 even if the last quote is no longer fresh. This
        # is a signal-tracking mark, not an executable broker fill.
        if now.time() >= C.force_exit:
            for symbol, active in list(self.active.items()):
                if symbol in quotes:
                    continue
                mark = float(active.metadata.get("last_price") or active.best_price)
                self._handle_events(active, self.exit_manager.on_tick(active, mark, now), now)
        return len(contexts)

    def _run(self):
        while not self._stop.is_set():
            try:
                now = self._now()
                if not self._bootstrapped:
                    if now.time() < ENGINE.prewarm_nse:
                        self._stop.wait(1.0)
                        continue
                    if self.engine.uni is None or self.engine.market_stream is None:
                        self._stop.wait(1.0)
                        continue
                    if not self._bootstrap(now):
                        self._stop.wait(1.0)
                        continue
                    now = self._now()
                if self._bootstrapped and self.universe is not self.engine.uni:
                    self._bootstrapped = False
                    continue
                self.poll_once(now)
            except Exception as exc:
                self._last_error = f"{type(exc).__name__}: {str(exc)[:160]}"
                log.exception("four-engine polling iteration failed")
                self._stop.wait(1.0)
            self._stop.wait(C.poll_interval_seconds)

    def diagnostics(self):
        return {
            "enabled": C.enabled,
            "paper_mode": C.paper_mode,
            "bootstrapped": self._bootstrapped,
            "polls": self._polls,
            "universe_size": len(self.universe.normal) if self.universe else 0,
            "warmup_ready": sum(bool(item and item.ready) for item in self.warmups.values()),
            "warmup_skipped": sum(not bool(item and item.ready) for item in self.warmups.values()),
            "index_spot_provider_configured": callable(self.spot_price_provider),
            "index_spot_missing_symbols": sorted(self._spot_missing_symbols),
            "active_signals": len(self.active),
            "last_error": self._last_error,
            "feed_adapter": self.adapter.diagnostics() if self.adapter else None,
            "evaluator": self.evaluator.diagnostics(),
            "risk": self.risk_book.diagnostics(self._now()),
            "notifier": self.notifier.diagnostics(),
            "context": self.context_factory.diagnostics() if self.context_factory else None,
            "backfill_pending": len(self._backfill_pending),
        }
