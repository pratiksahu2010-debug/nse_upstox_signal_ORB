"""Resolve one NSE midcap F&O stock universe plus every supported index derivative."""
import logging
import time as _time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Iterable, Optional

from . import symbols as S
from .common import SymbolInfo
from .config import IST, OPTION_MIN_DAYS
from .angelone import (instrument_key as angel_instrument_key, normalize_exchange,
                       stream_master as angel_stream_master)

log = logging.getLogger("universe")


@dataclass
class OptionRec:
    expiry: datetime
    strike: float
    otype: str
    key: str
    tsym: str
    lot: int


@dataclass
class Universe:
    normal: list = field(default_factory=list)
    options: dict = field(default_factory=dict)
    dropped: dict = field(default_factory=dict)
    built_on: str = ""
    configured_symbols: list = field(default_factory=list)
    ready: bool = True
    validation_errors: list = field(default_factory=list)
    spot_keys: dict = field(default_factory=dict)
    instrument_meta: dict = field(default_factory=dict)


def _pick_future(futs: list, today: datetime, roll_days: int = 2):
    live = sorted((f for f in futs if f[0].date() >= today.date()), key=lambda x: x[0])
    if not live:
        return None
    return next((f for f in live if (f[0].date() - today.date()).days >= roll_days), live[-1])


def expiry_to_date(value) -> Optional[datetime]:
    """Parse legacy fixture expiries without importing the retired Upstox client."""
    if value in (None, "", 0):
        return None
    try:
        stamp = float(value)
        if stamp > 1e11:
            stamp /= 1000.0
        return datetime.fromtimestamp(stamp, tz=IST)
    except (TypeError, ValueError, OverflowError):
        try:
            stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return stamp.replace(tzinfo=IST) if stamp.tzinfo is None else stamp.astimezone(IST)
        except (TypeError, ValueError, OverflowError):
            for fmt in ("%d-%b-%Y", "%d%b%Y", "%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d"):
                try:
                    return datetime.strptime(str(value), fmt).replace(tzinfo=IST)
                except (TypeError, ValueError):
                    continue
            return None


def resolve_nse(rows: Iterable[dict], today: datetime, stock_candidates: list,
                stock_reserve: list, extra_candidates: list = None, extra_reserve: list = None,
                index_allowlist: list = None, require_options: bool = False) -> Universe:
    """Compatibility resolver for deterministic legacy-format unit-test fixtures.

    Production calls resolve_angelone() against Angel One's OpenAPIScripMaster.
    """
    extra_candidates = extra_candidates or []
    extra_reserve = extra_reserve or []
    explicit_indices = set(index_allowlist or [])
    want = set(stock_candidates) | set(stock_reserve) | set(extra_candidates) | set(extra_reserve)
    eq: dict = {}
    fut_by_und: dict = {}
    index_futs: dict = {}
    opts: dict = {}
    horizon = today + timedelta(days=45)

    for row in rows:
        seg = row.get("segment")
        if seg == "NSE_EQ":
            sym = row.get("trading_symbol")
            if sym in want and row.get("instrument_type") == "EQ":
                eq[sym] = row
            continue
        if seg != "NSE_FO":
            continue
        und = row.get("underlying_symbol")
        exp = expiry_to_date(row.get("expiry"))
        if not und or exp is None or exp.date() < today.date():
            continue
        typ = row.get("instrument_type")
        underlying_type = str(row.get("underlying_type") or "").upper()
        if typ == "FUT":
            item = (exp, row.get("instrument_key"), int(row.get("lot_size") or 0),
                    row.get("trading_symbol", ""), float(row.get("tick_size") or 0.05))
            is_index = underlying_type == "INDEX" or und in explicit_indices
            if is_index and (not explicit_indices or und in explicit_indices):
                index_futs.setdefault(und, []).append(item)
            elif und in want:
                fut_by_und.setdefault(und, []).append(item)
        elif typ in ("CE", "PE") and exp <= horizon:
            is_index = underlying_type == "INDEX" or und in explicit_indices
            if und in want or (is_index and (not explicit_indices or und in explicit_indices)):
                opts.setdefault(und, []).append(OptionRec(
                    exp, float(row.get("strike_price") or 0), typ,
                    row.get("instrument_key", ""), row.get("trading_symbol", ""),
                    int(row.get("lot_size") or 0)))

    uni = Universe(built_on=today.strftime("%Y-%m-%d"), options=opts)
    dropped_stocks = []
    dropped_indices = sorted(explicit_indices - set(index_futs))

    def has_both_sides(name: str) -> bool:
        eligible = [o for o in opts.get(name, [])
                    if (o.expiry.date() - today.date()).days >= OPTION_MIN_DAYS]
        ce_expiries = {o.expiry for o in eligible if o.otype == "CE"}
        pe_expiries = {o.expiry for o in eligible if o.otype == "PE"}
        return bool(ce_expiries & pe_expiries)

    # Every index derivative discovered in the master, not a hard-coded five-index list.
    for name, futs in sorted(index_futs.items()):
        if require_options and not has_both_sides(name):
            dropped_indices.append(name)
            continue
        future = _pick_future(futs, today)
        if future:
            uni.normal.append(SymbolInfo(
                name, future[1], "normal", lot=future[2], tick=0.05,
                is_index=True, expiry=future[0].strftime("%d%b%y").upper(),
                underlying=name))
        else:
            dropped_indices.append(name)

    seen = set()
    for name in list(stock_candidates) + list(stock_reserve) + list(extra_candidates) + list(extra_reserve):
        if name in seen:
            continue
        seen.add(name)
        if len([x for x in uni.normal if not x.is_index]) >= len(stock_candidates):
            break
        cash = eq.get(name)
        futs = fut_by_und.get(name)
        if not cash or not futs or (require_options and not has_both_sides(name)):
            dropped_stocks.append(name)
            continue
        future = _pick_future(futs, today)
        if not future:
            dropped_stocks.append(name)
            continue
        uni.normal.append(SymbolInfo(name, cash["instrument_key"], "normal",
                                     lot=future[2], tick=0.05, underlying=name))

    uni.dropped = {
        "normal": dropped_stocks,
        "indices": dropped_indices,
    }
    return uni



def nearby_options(uni: Universe, underlying: str, spot: float, side: str,
                   today: datetime, candidate_count: int = 5) -> list[OptionRec]:
    """Return nearest-expiry contracts around ATM, nearest strike first."""
    records = uni.options.get(underlying) or []
    wanted = "CE" if side == "LONG" else "PE"
    records = [r for r in records if r.otype == wanted
               and (r.expiry.date() - today.date()).days >= OPTION_MIN_DAYS]
    if not records:
        return []
    expiry = min(r.expiry for r in records)
    same_expiry = [r for r in records if r.expiry == expiry]
    same_expiry.sort(key=lambda r: (abs(r.strike - spot), r.strike))
    out, seen = [], set()
    for rec in same_expiry:
        if rec.key in seen:
            continue
        seen.add(rec.key)
        out.append(rec)
        if len(out) >= max(1, int(candidate_count)):
            break
    return out



def angel_expiry_to_date(value) -> Optional[datetime]:
    """Parse SmartAPI master expiry strings such as 29JAN2027."""
    if value in (None, "", 0):
        return None
    text = str(value).strip().upper()
    for fmt in ("%d%b%Y", "%d%b%y", "%Y-%m-%d"):
        try:
            parsed = datetime.strptime(text, fmt)
            return parsed.replace(tzinfo=IST)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(text)
        return parsed.replace(tzinfo=IST) if parsed.tzinfo is None else parsed.astimezone(IST)
    except ValueError:
        return None


def resolve_angelone(rows: Iterable[dict], today: datetime, stock_candidates: list,
                     index_allowlist: list = None, require_options: bool = True) -> Universe:
    """Resolve the unchanged fixed universe from Angel One's OpenAPIScripMaster."""
    wanted = set(stock_candidates)
    explicit_indices = set(index_allowlist or [])
    horizon = today + timedelta(days=45)
    cash = {}
    index_spot = {}
    futures = {}
    options = {}
    metadata = {}

    for row in rows:
        if not isinstance(row, dict):
            continue
        exchange = normalize_exchange(row.get("exch_seg"))
        kind = str(row.get("instrumenttype") or "").upper()
        name = str(row.get("name") or "").upper()
        token = str(row.get("token") or "").strip()
        symbol = str(row.get("symbol") or "").strip()
        if not exchange or not token or not name:
            continue
        key = angel_instrument_key(exchange, token)
        try:
            lot = int(float(row.get("lotsize") or 0))
        except (TypeError, ValueError, OverflowError):
            lot = 0
        try:
            tick = float(row.get("tick_size") or 0) / 100.0
        except (TypeError, ValueError, OverflowError):
            tick = 0.05
        tick = tick if tick > 0 else 0.05
        meta = dict(row)
        meta["key"] = key

        if exchange == "NSE" and name in wanted and (
            kind == "EQ" or (not kind and symbol.upper().endswith("-EQ"))
        ):
            metadata[key] = meta
            cash[name] = {"key": key, "symbol": symbol, "lot": lot, "tick": tick}
            continue

        if exchange == "NSE" and name in explicit_indices and kind not in (
            "FUTIDX", "FUTSTK", "OPTIDX", "OPTSTK"
        ):
            metadata[key] = meta
            index_spot[name] = key
            continue

        if exchange != "NFO" or (name not in wanted and name not in explicit_indices):
            continue
        if kind not in ("FUTSTK", "FUTIDX", "OPTSTK", "OPTIDX"):
            continue
        expiry = angel_expiry_to_date(row.get("expiry"))
        if expiry is None or expiry.date() < today.date():
            continue
        if kind in ("FUTSTK", "FUTIDX"):
            metadata[key] = meta
            is_index = kind == "FUTIDX" or name in explicit_indices
            if is_index and name in explicit_indices:
                futures.setdefault(name, []).append(
                    (expiry, key, lot, symbol, tick)
                )
            elif not is_index and name in wanted:
                futures.setdefault(name, []).append(
                    (expiry, key, lot, symbol, tick)
                )
        elif kind in ("OPTSTK", "OPTIDX") and expiry <= horizon:
            metadata[key] = meta
            if name not in wanted and name not in explicit_indices:
                continue
            try:
                strike = float(row.get("strike") or 0) / 100.0
            except (TypeError, ValueError, OverflowError):
                continue
            option_type = "CE" if symbol.upper().endswith("CE") else (
                "PE" if symbol.upper().endswith("PE") else ""
            )
            if not option_type or strike <= 0:
                continue
            options.setdefault(name, []).append(
                OptionRec(expiry, strike, option_type, key, symbol, lot)
            )

    uni = Universe(
        built_on=today.strftime("%Y-%m-%d"),
        options=options,
        spot_keys=index_spot,
        instrument_meta=metadata,
    )
    dropped_stocks = []
    dropped_indices = sorted(explicit_indices - set(
        name for name in futures if any(
            str((metadata.get(item[1]) or {}).get("instrumenttype") or "").upper() == "FUTIDX"
            for item in futures[name]
        )
    ))

    def has_both_sides(name: str) -> bool:
        eligible = [item for item in options.get(name, [])
                    if (item.expiry.date() - today.date()).days >= OPTION_MIN_DAYS]
        calls = {item.expiry for item in eligible if item.otype == "CE"}
        puts = {item.expiry for item in eligible if item.otype == "PE"}
        return bool(calls & puts)

    for name in sorted(explicit_indices):
        futs = [item for item in futures.get(name, [])
                if str((metadata.get(item[1]) or {}).get("instrumenttype") or "").upper() == "FUTIDX"]
        if require_options and not has_both_sides(name):
            dropped_indices.append(name)
            continue
        future = _pick_future(futs, today)
        if future:
            uni.normal.append(SymbolInfo(
                name, future[1], "normal", lot=future[2], tick=future[4],
                is_index=True, expiry=future[0].strftime("%d%b%y").upper(),
                underlying=name,
            ))
        else:
            dropped_indices.append(name)

    for name in stock_candidates:
        futs = [item for item in futures.get(name, [])
                if str((metadata.get(item[1]) or {}).get("instrumenttype") or "").upper() == "FUTSTK"]
        if name not in cash or not futs or (require_options and not has_both_sides(name)):
            dropped_stocks.append(name)
            continue
        future = _pick_future(futs, today)
        if not future:
            dropped_stocks.append(name)
            continue
        uni.normal.append(SymbolInfo(
            name, cash[name]["key"], "normal", lot=future[2],
            tick=cash[name]["tick"], underlying=name,
        ))

    uni.dropped = {"normal": dropped_stocks, "indices": sorted(set(dropped_indices))}
    return uni


def build_universe(today: Optional[datetime] = None, nse_rows=None) -> Universe:
    today = today or datetime.now(IST)
    master_started = _time.monotonic()
    try:
        S.validate_fixed_universe()
        if nse_rows is not None:
            # Preserve the legacy fixture resolver for deterministic
            # legacy fixtures; production always consumes Angel One's master.
            uni = resolve_nse(
                nse_rows, today, S.FIXED_STOCK_SYMBOLS, [],
                index_allowlist=S.FIXED_INDEX_SYMBOLS, require_options=True,
            )
        else:
            uni = resolve_angelone(
                angel_stream_master(), today, S.FIXED_STOCK_SYMBOLS,
                index_allowlist=S.FIXED_INDEX_SYMBOLS, require_options=True,
            )
    except Exception:
        log.exception("Angel One instrument-master download/parse/resolve failed after %.2fs",
                      _time.monotonic() - master_started)
        raise
    log.info("Angel One instrument-master download/parse/resolve completed in %.2fs",
             _time.monotonic() - master_started)
    uni.configured_symbols = list(S.FIXED_FNO_SYMBOLS)
    stock_count = sum(not item.is_index for item in uni.normal)
    index_count = sum(item.is_index for item in uni.normal)
    log.info(
        "fixed F&O universe via Angel One: configured=%d active=%d stocks=%d indices=%d invalid=%s",
        len(uni.configured_symbols), len(uni.normal), stock_count, index_count, uni.dropped,
    )
    configured = set(uni.configured_symbols)
    validated = {item.symbol for item in uni.normal}
    missing = sorted(configured - validated)
    unexpected = sorted(validated - configured)
    validation_errors = []
    if len(uni.configured_symbols) != S.EXPECTED_UNIVERSE_SIZE:
        validation_errors.append(
            f"configured universe count {len(uni.configured_symbols)} != {S.EXPECTED_UNIVERSE_SIZE}"
        )
    if len(uni.normal) != S.EXPECTED_UNIVERSE_SIZE:
        validation_errors.append(
            f"validated universe count {len(uni.normal)} != {S.EXPECTED_UNIVERSE_SIZE}"
        )
    if missing:
        validation_errors.append(f"missing configured underlyings: {missing}")
    if unexpected:
        validation_errors.append(f"unexpected underlyings: {unexpected}")
    uni.validation_errors = validation_errors
    uni.ready = not validation_errors
    if not uni.ready:
        log.error("fixed F&O universe is incomplete: %s", validation_errors)
    return uni

def pick_option(uni: Universe, underlying: str, spot: float, side: str,
                today: datetime, is_index: bool) -> Optional[OptionRec]:
    """Nearest available expiry, ATM CE for LONG or PE for SHORT."""
    records = uni.options.get(underlying) or []
    wanted = "CE" if side == "LONG" else "PE"
    records = [r for r in records if r.otype == wanted
               and (r.expiry.date() - today.date()).days >= OPTION_MIN_DAYS]
    if not records:
        return None
    expiry = min(r.expiry for r in records)
    same_expiry = [r for r in records if r.expiry == expiry]
    return min(same_expiry, key=lambda r: abs(r.strike - spot))
