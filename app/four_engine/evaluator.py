"""Run four independent engines against one shared strategy context."""
import logging
from collections import Counter

from . import gap_go, orb, pdh_pdl, vwap_pullback
from .config import FOUR_ENGINE_CONFIG as C
from .persistence import ConditionPersistence
from .risk import choose_priority

log = logging.getLogger("four_engine.evaluator")

ENGINES = {
    "gap_go": gap_go,
    "orb": orb,
    "pdh_pdl": pdh_pdl,
    "vwap_pullback": vwap_pullback,
}


class FourEngineEvaluator:
    def __init__(self, risk_book, persistence=None):
        self.risk_book = risk_book
        self.persistence = persistence or ConditionPersistence()
        self.rejections = Counter()
        self.qualifications = Counter()

    def evaluate(self, ctx, last_tick_age_seconds, now_monotonic=None):
        if last_tick_age_seconds is None or last_tick_age_seconds > C.max_quote_age_seconds:
            for engine in ENGINES:
                for side in ("CALL", "PUT"):
                    self.persistence.clear((engine, ctx.symbol, side))
            self.rejections["symbol_tick_stale"] += 1
            return None

        ready = []
        for engine_name in C.engine_priority:
            engine = ENGINES[engine_name]
            if not getattr(C, f"enable_{engine_name}", True):
                for side in ("CALL", "PUT"):
                    self.persistence.clear((engine_name, ctx.symbol, side))
                continue
            for side in ("CALL", "PUT"):
                key = (engine_name, ctx.symbol, side)
                result = engine.evaluate(ctx, side)
                if result.setup is None:
                    self.persistence.observe(key, False, now_monotonic)
                    reason = result.rejection or "setup_not_qualified"
                    self.rejections[f"{engine_name}:{reason}"] += 1
                    log.debug("four-engine rejected symbol=%s engine=%s side=%s rule=%s",
                              ctx.symbol, engine_name, side, reason)
                    continue
                self.qualifications[f"{engine_name}:{side}"] += 1
                if not self.persistence.observe(key, True, now_monotonic):
                    continue
                risk_reason = self.risk_book.can_open(
                    result.setup, ctx.now, last_tick_age_seconds
                )
                if risk_reason:
                    self.rejections[f"{engine_name}:{risk_reason}"] += 1
                    log.info("four-engine blocked symbol=%s engine=%s side=%s rule=%s",
                             ctx.symbol, engine_name, side, risk_reason)
                    continue
                ready.append(result.setup)

        if not ready:
            return None
        return choose_priority(ready)[0]

    def diagnostics(self):
        return {
            "rejections": dict(self.rejections),
            "qualifications": dict(self.qualifications),
            "persistence": self.persistence.diagnostics(),
            "engines": [name for name in C.engine_priority
                        if getattr(C, f"enable_{name}", True)],
        }
