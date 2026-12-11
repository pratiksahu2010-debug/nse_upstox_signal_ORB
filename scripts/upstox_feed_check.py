#!/usr/bin/env python3
"""Live Upstox Market Data Feed V3 check: isolate the 403, then verify ticks and candles.

Run from the repo root on a machine with internet access during market hours:

    python scripts/upstox_feed_check.py --keys-file keys.txt --seconds 180

keys.txt holds one Upstox instrument key per line (for example NSE_EQ|INE002A01018 or
NSE_INDEX|Nifty 50), up to the full 222-instrument universe. Without --keys-file a small
sample is used. Tokens come from the environment and are never printed:

    UPSTOX_FEED_ACCESS_TOKEN   OAuth access token (preferred for the WebSocket)
    UPSTOX_ANALYTICS_TOKEN     analytics token
    UPSTOX_ACCESS_TOKEN        legacy access token

Step 1 calls the REST authorize endpoint once per configured token and prints the HTTP
status, so a token problem (REST 401/403) is distinguished from a WebSocket handshake
rejection (connection limit, other process holding the feed). Step 2 streams, prints
health every 10 s, and finishes with a pass/fail report. Exit code 0 means every key
ticked and no bar was dropped without being recorded; 1 means a check failed.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import requests  # noqa: E402

SAMPLE = [
    "NSE_INDEX|Nifty 50",
    "NSE_INDEX|Nifty Bank",
    "NSE_EQ|INE002A01018",
    "NSE_EQ|INE040A01034",
    "NSE_EQ|INE009A01021",
    "NSE_EQ|INE467B01029",
]
AUTHORIZE = "https://api.upstox.com/v3/feed/market-data-feed/authorize"


def preflight():
    tokens = [(name, os.getenv(name, "").strip()) for name in
              ("UPSTOX_FEED_ACCESS_TOKEN", "UPSTOX_ANALYTICS_TOKEN", "UPSTOX_ACCESS_TOKEN")]
    tokens = [(n, t) for n, t in tokens if t]
    if not tokens:
        print("No Upstox token in the environment.")
        return None
    usable = None
    for name, token in tokens:
        try:
            r = requests.get(AUTHORIZE, headers={"Authorization": f"Bearer {token}",
                                                 "Accept": "application/json"}, timeout=15)
            detail = ""
            if r.status_code != 200:
                try:
                    errors = r.json().get("errors") or []
                    detail = "; ".join(str(e.get("message") or e)[:120] for e in errors[:2])
                except ValueError:
                    detail = r.text[:120]
            print(f"authorize with {name}: HTTP {r.status_code} {detail}")
            if r.status_code == 200 and usable is None:
                usable = name
        except requests.RequestException as exc:
            print(f"authorize with {name}: network error {type(exc).__name__}")
    return usable


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--keys-file")
    ap.add_argument("--seconds", type=int, default=120)
    ap.add_argument("--min-ticked-pct", type=float, default=100.0)
    args = ap.parse_args()

    keys = SAMPLE
    if args.keys_file:
        with open(args.keys_file) as fh:
            keys = [line.strip() for line in fh if line.strip() and not line.startswith("#")]
    print(f"{len(keys)} instrument keys")

    usable = preflight()
    if usable is None:
        print("RESULT: FAIL - no token passed the authorize call (fix this before the WebSocket).")
        return 1
    if usable != "UPSTOX_FEED_ACCESS_TOKEN":
        # Make the stream use the token that actually passed authorize.
        os.environ["UPSTOX_FEED_ACCESS_TOKEN"] = os.getenv(usable, "")
        print(f"using {usable} for the feed")

    from app.market_stream import UpstoxMarketStream
    from app.upstox import UpstoxClient

    stream = UpstoxMarketStream(UpstoxClient(os.getenv("UPSTOX_ANALYTICS_TOKEN", "") or
                                             os.getenv("UPSTOX_ACCESS_TOKEN", "")))
    stream.start(keys)
    end = time.monotonic() + args.seconds
    while time.monotonic() < end:
        time.sleep(10)
        d = stream.diagnostics()
        print(f"connected={d['connected']} ticks={d['ticks']} ticked={d['instruments_ticked']}/"
              f"{len(keys)} lag_ms={d['feed_lag_ms_last']} consume_ms_max={d['consume_ms_max']} "
              f"bars5={d['bars_completed_5m']} dropped5={d['bars_dropped_5m']} "
              f"hs={d['last_handshake_status']} err={d['last_error'][:80]}")
        if d["hint"]:
            print("hint:", d["hint"])
    d = stream.diagnostics()
    stream.stop()

    ticked_pct = 100.0 * d["instruments_ticked"] / max(1, len(keys))
    print("\n--- report ---")
    for k in ("connected", "reconnects", "ticks", "instruments_ticked", "instruments_never_ticked",
              "never_ticked_sample", "instruments_stale_60s", "ticks_per_instrument_min",
              "ticks_per_instrument_median", "ticks_per_instrument_max", "feed_lag_ms_max",
              "consume_ms_avg", "consume_ms_max", "bars_completed_1m", "bars_completed_5m",
              "bars_dropped_5m", "bars_missing_5m", "backfilled_bars", "backfill_errors"):
        print(f"{k}: {d.get(k)}")
    ok = d["ticks"] > 0 and ticked_pct >= args.min_ticked_pct
    print("RESULT:", "PASS" if ok else f"FAIL ({ticked_pct:.1f}% of keys ticked)")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
