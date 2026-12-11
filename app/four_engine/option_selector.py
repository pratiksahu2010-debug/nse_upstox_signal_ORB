"""ATM / one-strike-ITM option selection with strict quote-spread checks."""
from dataclasses import dataclass
import math
from datetime import datetime, timezone, timedelta
import time

from ..config import OPTION_MIN_DAYS
from .config import FOUR_ENGINE_CONFIG as C


@dataclass(frozen=True)
class OptionSelection:
    instrument_key: str
    trading_symbol: str
    option_type: str
    strike: float
    expiry: datetime
    premium: float
    bid: float
    ask: float
    spread_pct: float
    quote_timestamp_ms: int
    selection: str


def _number(value):
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def fresh_index_spot_price(raw_quote, now_epoch: float,
                           max_age_seconds: float = 5.0):
    """Validate the injected spot provider's {ltp, exchange_ts_ms} quote."""
    if not isinstance(raw_quote, dict):
        return None, "index_spot_quote_missing"
    price = _number(raw_quote.get("ltp", raw_quote.get("last_price")))
    try:
        stamp = int(raw_quote.get("exchange_ts_ms"))
    except (TypeError, ValueError, OverflowError):
        return None, "index_spot_timestamp_missing"
    age = float(now_epoch) - stamp / 1000.0
    if price is None:
        return None, "index_spot_price_invalid"
    if not math.isfinite(age) or age < 0 or age > max_age_seconds:
        return None, "index_spot_quote_stale"
    return price, None


def option_strike_reference(is_index: bool, underlying_price: float,
                            spot_price=None):
    """Use index spot for strikes and cash-equity price for stock strikes.

    Index futures remain the source for strategy levels and risk. If an index
    spot quote is unavailable, return None rather than silently using futures.
    """
    candidate = spot_price if is_index else underlying_price
    try:
        value = float(candidate)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) and value > 0 else None


class OptionSelector:
    def __init__(self, max_quote_age_seconds=5.0):
        self.max_quote_age_seconds = float(max_quote_age_seconds)

    def _ordered_candidates(self, contracts, side, spot, today):
        wanted = "CE" if side == "CALL" else "PE"
        first_valid_day = today.date() + timedelta(days=max(0, int(OPTION_MIN_DAYS)))
        rows = [
            row for row in contracts
            if getattr(row, "otype", None) == wanted
            and getattr(row, "key", None)
            and getattr(row, "expiry", None) is not None
            and row.expiry.date() >= first_valid_day
        ]
        if not rows:
            return []
        nearest_expiry = min(row.expiry for row in rows)
        rows = [row for row in rows if row.expiry == nearest_expiry]
        atm = min(rows, key=lambda row: abs(float(row.strike) - spot))
        itm = None
        atm_strike = float(atm.strike)
        if side == "CALL":
            # If the nearest strike is already below spot, step one listed
            # strike further ITM; otherwise choose the nearest strike below spot.
            eligible = [
                row for row in rows
                if float(row.strike) < (atm_strike if atm_strike < spot else spot)
            ]
            if eligible:
                itm = max(eligible, key=lambda row: float(row.strike))
        else:
            # Mirror the CALL rule for puts.
            eligible = [
                row for row in rows
                if float(row.strike) > (atm_strike if atm_strike > spot else spot)
            ]
            if eligible:
                itm = min(eligible, key=lambda row: float(row.strike))
        ordered = []
        if C.option_atm_allowed:
            ordered.append((atm, "ATM"))
        if itm is not None and itm.key != atm.key:
            ordered.append((itm, "ONE_STRIKE_ITM"))
        return ordered

    def select(self, contracts, side, spot, is_index, quote_provider,
               now_epoch=None, today=None):
        side = side.upper()
        if side not in {"CALL", "PUT"} or _number(spot) is None:
            return None, "invalid_side_or_spot"
        now_epoch = time.time() if now_epoch is None else float(now_epoch)
        if not math.isfinite(now_epoch):
            return None, "invalid_quote_reference_time"
        today = today or datetime.now(timezone.utc)
        candidates = self._ordered_candidates(contracts, side, float(spot), today)
        if not candidates:
            return None, "no_contracts_for_nearest_valid_expiry"

        spread_limit = (
            C.option_index_max_spread_pct if is_index
            else C.option_stock_max_spread_pct
        )
        failures = []
        for contract, selection in candidates:
            raw = quote_provider(contract.key)
            if not isinstance(raw, dict):
                failures.append("option_quote_missing")
                continue
            bid, ask = _number(raw.get("bid")), _number(raw.get("ask"))
            stamp = raw.get("exchange_ts_ms")
            try:
                stamp = int(stamp)
            except (TypeError, ValueError, OverflowError):
                failures.append("option_quote_timestamp_missing")
                continue
            age = now_epoch - stamp / 1000.0
            if age < 0 or age > self.max_quote_age_seconds:
                failures.append("option_quote_stale")
                continue
            if bid is None or ask is None or ask < bid:
                failures.append("option_depth_invalid")
                continue
            mid = (bid + ask) / 2.0
            spread = (ask - bid) / mid * 100.0 if mid > 0 else float("inf")
            if not math.isfinite(spread) or spread > spread_limit:
                failures.append("option_spread_too_wide")
                continue
            return OptionSelection(
                instrument_key=contract.key, trading_symbol=getattr(contract, "tsym", ""),
                option_type=contract.otype, strike=float(contract.strike),
                expiry=contract.expiry, premium=ask, bid=bid, ask=ask,
                spread_pct=spread, quote_timestamp_ms=stamp, selection=selection,
            ), None
        return None, failures[-1] if failures else "no_eligible_option_quote"
