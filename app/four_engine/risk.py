"""Persistent signal limits, daily stop-loss circuit breaker and cooldowns."""
from datetime import datetime, timedelta
from .config import FOUR_ENGINE_CONFIG as C


def _stamp(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


class RiskBook:
    def __init__(self, state_store=None):
        self.state_store = state_store
        self.state = (state_store.load_state() if state_store else {}) or {}
        self.state.setdefault("active", {})
        self.state.setdefault("daily", {})
        self.state.setdefault("cooldowns", {})
        self.state.setdefault("used", {})
        self.state.setdefault("notifications", {})
        self.state.setdefault("history", [])

    def _persist(self):
        if self.state_store:
            self.state_store.save_state(self.state)

    @staticmethod
    def _day(now):
        return now.date().isoformat()

    @staticmethod
    def _used_key(setup, day):
        return "|".join((day, setup.engine, setup.symbol, setup.side))

    @staticmethod
    def _cooldown_key(symbol, side):
        return f"{symbol}|{side}"

    def can_open(self, setup, now, last_tick_age_seconds):
        if last_tick_age_seconds is None or last_tick_age_seconds > C.max_quote_age_seconds:
            return "symbol_tick_stale"
        day = self._day(now)
        daily = self.state["daily"].get(day, {})
        if int(daily.get("stop_losses", 0)) >= C.max_stop_losses_per_day:
            return "daily_stop_loss_limit_reached"
        if setup.symbol in self.state["active"]:
            return "symbol_already_has_active_signal"
        cooldown = _stamp(self.state["cooldowns"].get(self._cooldown_key(setup.symbol, setup.side)))
        if cooldown and now < cooldown:
            return "same_direction_cooldown_active"
        if self.state["used"].get(self._used_key(setup, day)):
            return "engine_symbol_direction_already_signaled_today"
        return None

    def record_open(self, setup, signal_id, now, signal_payload):
        day = self._day(now)
        used_key = self._used_key(setup, day)
        if self.state["used"].get(used_key) or setup.symbol in self.state["active"]:
            return False
        self.state["used"][used_key] = True
        daily = self.state["daily"].setdefault(day, {"stop_losses": 0, "signals": 0})
        daily["signals"] = int(daily.get("signals", 0)) + 1
        self.state["active"][setup.symbol] = {
            "signal_id": signal_id, "engine": setup.engine, "symbol": setup.symbol,
            "side": setup.side, "opened_at": now.isoformat(), "payload": signal_payload,
        }
        self.state["history"].append({
            "signal_id": signal_id, "engine": setup.engine, "symbol": setup.symbol,
            "side": setup.side, "entry": setup.trigger_price,
            "stop": setup.stop_price, "opened_at": now.isoformat(),
            "status": "OPEN", "reason": "",
        })
        self.state["history"] = self.state["history"][-5000:]
        self._persist()
        return True

    def update_active(self, symbol, signal_payload):
        active = self.state["active"].get(symbol)
        if active is None:
            return False
        active["payload"] = signal_payload
        self._persist()
        return True

    def record_exit(self, symbol, side, now, reason):
        active = self.state["active"].pop(symbol, None)
        if active is None:
            return False
        signal_id = active.get("signal_id")
        for item in reversed(self.state["history"]):
            if item.get("signal_id") == signal_id:
                item["status"] = "CLOSED"
                item["reason"] = reason
                item["closed_at"] = now.isoformat()
                break
        day = self._day(now)
        daily = self.state["daily"].setdefault(day, {"stop_losses": 0, "signals": 0})
        if reason == "STOP_LOSS":
            daily["stop_losses"] = int(daily.get("stop_losses", 0)) + 1
        self.state["cooldowns"][self._cooldown_key(symbol, side)] = (
            now + timedelta(minutes=C.same_direction_cooldown_minutes)
        ).isoformat()
        self._persist()
        return True

    def claim_notification(self, event_id, message):
        current = self.state["notifications"].get(event_id)
        # Event IDs are idempotency keys. Once dispatch begins, never queue
        # the same Telegram event again, including after an ambiguous timeout.
        if current and current.get("status") in {"queued", "dispatching", "sent", "failed"}:
            return False
        self.state["notifications"][event_id] = {
            "status": "queued", "message": message,
        }
        self._persist()
        return True

    def mark_notification(self, event_id, status):
        row = self.state["notifications"].get(event_id)
        if row is None:
            return False
        row["status"] = status
        self._persist()
        return True

    def pending_notifications(self):
        return [
            (event_id, row.get("message", ""))
            for event_id, row in self.state["notifications"].items()
            if row.get("status") == "queued" and row.get("message")
        ]

    def active_signals(self):
        return {key: dict(value) for key, value in self.state["active"].items()}

    def today_signals(self, now):
        day = self._day(now)
        return [dict(item) for item in self.state["history"]
                if str(item.get("opened_at", "")).startswith(day)]

    def daily_counts(self, now):
        return dict(self.state["daily"].get(self._day(now), {}))

    def diagnostics(self, now):
        counts = self.daily_counts(now)
        return {
            "active_symbols": len(self.state["active"]),
            "signals_today": int(counts.get("signals", 0)),
            "stop_losses_today": int(counts.get("stop_losses", 0)),
            "stop_loss_limit": C.max_stop_losses_per_day,
            "new_signals_blocked_for_day": int(counts.get("stop_losses", 0)) >= C.max_stop_losses_per_day,
        }


def choose_priority(setups):
    rank = {name: index for index, name in enumerate(C.engine_priority)}
    return sorted(setups, key=lambda item: rank.get(item.engine, len(rank)))
