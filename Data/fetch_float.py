#!/usr/bin/env python3
"""
Data/fetch_float.py

Build a `float.csv` (symbol -> float shares) for use with `scan_momentum.py --float-csv`.

Source: Yahoo Finance via the `yfinance` package (free). NOTE this returns the CURRENT
float, not the point-in-time float on a historical day. Small-cap runners dilute often, so
treat it as an approximation. (For true point-in-time shares outstanding, parse SEC EDGAR
companyfacts instead.)

You only need float for the names the scanner surfaces, so feed it candidate symbols rather
than the whole market.

Symbol sources (combined, de-duplicated):
  --symbols AAPL TSLA ...                 explicit list
  --candidates-csv momentum_candidates.2026-01-05.csv   reads the 'symbol' column
  --candidates-glob 'databento_out/momentum_candidates.*.csv'  all candidate files
  --pairs-csv Data/downloaded_pairs.databento_out.csv   reads the 'symbol' column

Output columns: symbol, float_shares, shares_outstanding, source, fetched_at

By default, symbols already present in --out (with a non-empty float) are skipped to avoid
re-fetching; pass --refresh to re-fetch everything.

Examples
--------
python Data/fetch_float.py --symbols MNTS APVO STSS --out Data/float.csv
python Data/fetch_float.py --candidates-csv databento_out/momentum_candidates.2026-01-05.csv --out Data/float.csv
"""

from __future__ import annotations

import argparse
import csv
import glob
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
from typing import Iterable, Optional, Sequence


def _require_yfinance():
    """
    Import yfinance on demand.

    Kept out of module scope so run_pipeline.py (which imports this module for its float helpers)
    and `--help` still work in environments without the optional Yahoo dependency installed.
    """
    import yfinance as yf  # noqa: PLC0415 - deliberately deferred; see docstring
    return yf


def _read_symbol_column(path: Path) -> list[str]:
    out: list[str] = []
    with path.open(newline="") as fh:
        r = csv.DictReader(fh)
        if r.fieldnames is None:
            return out
        # tolerate 'symbol' | 'ticker'
        key = next((c for c in r.fieldnames if c.lower().strip() in ("symbol", "ticker", "sym")), None)
        if key is None:
            return out
        for row in r:
            s = (row.get(key) or "").strip().upper()
            if s:
                out.append(s)
    return out


def collect_symbols(args: argparse.Namespace) -> list[str]:
    syms: list[str] = []
    if args.symbols:
        syms += [s.strip().upper() for s in args.symbols if s.strip()]
    if args.candidates_csv:
        syms += _read_symbol_column(Path(args.candidates_csv))
    if args.candidates_glob:
        for p in glob.glob(args.candidates_glob):
            syms += _read_symbol_column(Path(p))
    if args.pairs_csv:
        syms += _read_symbol_column(Path(args.pairs_csv))
    # stable de-dup
    seen: set[str] = set()
    uniq: list[str] = []
    for s in syms:
        if s not in seen:
            seen.add(s)
            uniq.append(s)
    return uniq


def load_existing(out_path: Path) -> dict[str, dict[str, str]]:
    rows: dict[str, dict[str, str]] = {}
    if not out_path.exists():
        return rows
    with out_path.open(newline="") as fh:
        for row in csv.DictReader(fh):
            sym = (row.get("symbol") or "").strip().upper()
            if sym:
                rows[sym] = row
    return rows


def fetch_one(symbol: str) -> dict[str, Optional[float]]:
    """Return float_shares / shares_outstanding for a symbol (None if unavailable)."""
    info: dict = {}
    try:
        info = _require_yfinance().Ticker(symbol).get_info() or {}
    except Exception:  # noqa: BLE001 - per-symbol best-effort; keep going
        info = {}

    def _num(v) -> Optional[float]:
        try:
            f = float(v)
            return f if f > 0 else None
        except (TypeError, ValueError):
            return None

    return {
        "float_shares": _num(info.get("floatShares")),
        "shares_outstanding": _num(info.get("sharesOutstanding"))
        or _num(info.get("impliedSharesOutstanding")),
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Fetch share float (Yahoo Finance) into a float.csv for scan_momentum.py.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--symbols", nargs="*", default=[], help="Explicit symbols.")
    p.add_argument("--candidates-csv", default="", help="momentum_candidates.<day>.csv (reads 'symbol').")
    p.add_argument("--candidates-glob", default="", help="Glob of candidate CSVs, e.g. 'databento_out/momentum_candidates.*.csv'.")
    p.add_argument("--pairs-csv", default="", help="downloaded_pairs-style CSV (reads 'symbol').")
    p.add_argument("--out", default=str(datapaths.FLOAT_CSV), help="Output float CSV path.")
    p.add_argument("--refresh", action="store_true", help="Re-fetch symbols even if already present in --out.")
    p.add_argument("--sleep", type=float, default=0.4, help="Delay between requests (be polite to Yahoo).")
    args = p.parse_args(argv)

    symbols = collect_symbols(args)
    if not symbols:
        raise SystemExit(
            "No symbols. Provide --symbols and/or --candidates-csv/--candidates-glob/--pairs-csv."
        )

    out_path = Path(args.out)
    existing = load_existing(out_path)

    to_fetch = [
        s
        for s in symbols
        if args.refresh or not (existing.get(s, {}).get("float_shares") or "").strip()
    ]
    print(f"{len(symbols)} unique symbols; fetching {len(to_fetch)} (skipping {len(symbols) - len(to_fetch)} already known).")

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    missing: list[str] = []
    for i, sym in enumerate(to_fetch, 1):
        vals = fetch_one(sym)
        fl = vals["float_shares"]
        so = vals["shares_outstanding"]
        existing[sym] = {
            "symbol": sym,
            "float_shares": "" if fl is None else str(int(fl)),
            "shares_outstanding": "" if so is None else str(int(so)),
            "source": "yfinance",
            "fetched_at": now,
        }
        status = f"float={int(fl):,}" if fl is not None else ("no float; SO=%s" % (f"{int(so):,}" if so else "n/a"))
        print(f"  [{i}/{len(to_fetch)}] {sym}: {status}")
        if fl is None:
            missing.append(sym)
        if args.sleep > 0 and i < len(to_fetch):
            time.sleep(args.sleep)

    # Write merged output.
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fields = ["symbol", "float_shares", "shares_outstanding", "source", "fetched_at"]
    with out_path.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for sym in sorted(existing):
            row = existing[sym]
            w.writerow({k: row.get(k, "") for k in fields})

    print(f"\nWrote {len(existing)} rows -> {out_path}")
    if missing:
        print(f"No float from Yahoo for {len(missing)} symbols (delisted/illiquid?): {missing}")
        print("  -> these will be dropped by --max-float unless you pass --keep-unknown-float to scan_momentum.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
