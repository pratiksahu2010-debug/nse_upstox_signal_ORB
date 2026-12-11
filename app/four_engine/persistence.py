"""Three-second condition persistence over sampled latest-quote snapshots.

Because Option A polls a latest-value cache rather than receiving every tick,
this gate can only confirm that sampled snapshots remained qualifying. It
cannot prove every intervening exchange tick satisfied the condition.
"""
import time

from .config import FOUR_ENGINE_CONFIG


class ConditionPersistence:
    def __init__(self, duration_seconds=None):
        self.duration = (
            FOUR_ENGINE_CONFIG.condition_persistence_seconds
            if duration_seconds is None else max(0.0, float(duration_seconds))
        )
        self._first_seen = {}

    def observe(self, key, qualifies: bool, now_monotonic=None) -> bool:
        now = time.monotonic() if now_monotonic is None else float(now_monotonic)
        if not qualifies:
            self._first_seen.pop(key, None)
            return False
        first = self._first_seen.setdefault(key, now)
        return now - first >= self.duration

    def clear(self, key=None):
        if key is None:
            self._first_seen.clear()
        else:
            self._first_seen.pop(key, None)

    def diagnostics(self):
        return {"tracked_conditions": len(self._first_seen),
                "persistence_seconds": self.duration,
                "basis": "sampled_latest_quote_cache"}
