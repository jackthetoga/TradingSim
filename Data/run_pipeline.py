#!/usr/bin/env python3
"""
Data/run_pipeline.py

One-shot Ross Cameron momentum pipeline: SCAN -> FETCH FLOAT -> FILTER -> (optional) DOWNLOAD.

This chains the three steps in a single process so:
  - the full-universe daily scan runs only ONCE, and
  - Yahoo float is fetched only for the price/%change/relvol pre-candidates (not the whole market).

Steps
-----
1. Scan the full US-equities universe (daily bars) and compute momentum metrics for --day.
2. Apply the non-float filters (price band, % change, relative volume, min volume) -> pre-candidates.
3. Fetch current float (yfinance) for those pre-candidates and merge into --float-csv.
4. Apply the low-float cut, rank, keep top-N, write momentum_candidates.<day>.csv.
5. (optional --download) pull intraday data for the survivors (default 07:00-10:30 ET).

API KEY
-------
Databento needs DATABENTO_API_KEY. The script looks for it in this order:
  1. --api-key on the command line (least safe; visible in shell history)
  2. DATABENTO_API_KEY environment variable   <-- recommended
  3. --api-key-file <path>
  4. a `.env` file in the repo root containing a line `DATABENTO_API_KEY=db-...`
  5. `Data/.databento_key` containing just the key
(.env, *.key and Data/.databento_key are gitignored.) yfinance needs no key.

Examples
--------
export DATABENTO_API_KEY=db-xxxxxxxx
python Data/run_pipeline.py --day 2026-01-05 --max-float 20000000 --download --top-n 5 --skip-mbp10
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files as market  # noqa: E402
from typing import Optional, Sequence

# Make sibling modules importable whether run from repo root or Data/.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import pandas as pd  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

import scan_momentum as sm  # noqa: E402
import fetch_float as ff  # noqa: E402


REPO_ROOT = Path(__file__).resolve().parent.parent


def resolve_api_key(args: argparse.Namespace) -> str:
    """Find the Databento API key from CLI/env/files (see module docstring)."""
    if args.api_key:
        return args.api_key.strip()
    if os.environ.get("DATABENTO_API_KEY"):
        return os.environ["DATABENTO_API_KEY"].strip()

    candidates = []
    if args.api_key_file:
        candidates.append(Path(args.api_key_file))
    candidates += [REPO_ROOT / ".env", REPO_ROOT / "Data" / ".databento_key"]

    for path in candidates:
        if not path.exists():
            continue
        text = path.read_text().strip()
        if path.name == ".env":
            for line in text.splitlines():
                line = line.strip()
                if line.startswith("DATABENTO_API_KEY"):
                    return line.split("=", 1)[1].strip().strip('"').strip("'")
        else:
            # plain key file: first non-empty line
            for line in text.splitlines():
                if line.strip():
                    return line.strip()

    raise SystemExit(
        "No Databento API key found. Set it one of these ways:\n"
        "  export DATABENTO_API_KEY=db-...        (recommended)\n"
        "  --api-key db-...\n"
        "  --api-key-file /path/to/keyfile\n"
        "  put `DATABENTO_API_KEY=db-...` in a .env file at the repo root\n"
        "  put the key in Data/.databento_key"
    )


def fetch_float_for(symbols: Sequence[str], out_csv: Path, *, refresh: bool, sleep: float) -> pd.DataFrame:
    """Fetch float for `symbols` (skipping known ones unless refresh), merge into out_csv, return a float_df."""
    existing = ff.load_existing(out_csv)
    to_fetch = [
        s for s in symbols
        if refresh or not (existing.get(s, {}).get("float_shares") or "").strip()
    ]
    print(f"[float] {len(symbols)} pre-candidates; fetching {len(to_fetch)} from Yahoo "
          f"(skipping {len(symbols) - len(to_fetch)} already known).")

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for i, sym in enumerate(to_fetch, 1):
        vals = ff.fetch_one(sym)
        fl, so = vals["float_shares"], vals["shares_outstanding"]
        existing[sym] = {
            "symbol": sym,
            "float_shares": "" if fl is None else str(int(fl)),
            "shares_outstanding": "" if so is None else str(int(so)),
            "source": "yfinance",
            "fetched_at": now,
        }
        if sleep > 0 and i < len(to_fetch):
            import time
            time.sleep(sleep)

    # Persist merged float.csv.
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    import csv as _csv
    fields = ["symbol", "float_shares", "shares_outstanding", "source", "fetched_at"]
    with out_csv.open("w", newline="") as fh:
        w = _csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for sym in sorted(existing):
            w.writerow({k: existing[sym].get(k, "") for k in fields})

    # Return a float_df for the requested symbols.
    return sm.load_float_csv(out_csv)


def export_clean_tape(out_dir: Path, day: str, rctrader_dir: Path) -> None:
    """Refresh `<out_dir>/clean` for `day` using RCTrader's TRF phantom filter."""
    script = rctrader_dir / "tools" / "export_clean_tape.py"
    if not script.exists():
        print(f"[clean] WARNING: {script} not found; {day} was NOT cleaned of TRF phantom prints.")
        return
    book = market.resolve(out_dir, day, market.BOOK)
    if not book.is_file():
        print(f"[clean] WARNING: no mbp-10 book for {day}; the TRF filter needs it, so {day} was NOT cleaned.")
        return
    tape = market.resolve(out_dir, day, market.TAPE)
    if not tape.is_file():
        print(f"[clean] WARNING: no trade tape for {day}; skipping clean export.")
        return

    clean = out_dir / "clean"
    source = market.parse(tape).source
    destination = market.resolve(clean, day, market.TAPE, source=source)
    if source is None and market.parse(destination).source is not None:
        raise ValueError(f"Cannot replace {destination} from a tape of unknown origin")

    # The exporter skips existing days. Give it only this session and an empty clean/
    # so a failed export cannot remove the last good tape or break a legacy symlink.
    clean.mkdir(exist_ok=True)
    if clean.samefile(out_dir):
        raise ValueError("The clean directory must not point to the raw data directory")
    print(f"[clean] exporting TRF-cleaned tape -> {destination}")
    with tempfile.TemporaryDirectory(dir=clean, prefix=".refresh-") as temp:
        stage = Path(temp).resolve()
        for raw in (book, tape):
            (stage / raw.name).symlink_to(raw.resolve())
        subprocess.run([sys.executable, "-B", str(script.resolve()), "--src", str(stage)],
                       cwd=rctrader_dir, check=True)
        staged_clean = stage / "clean"
        fresh = market.resolve(staged_clean, day, market.TAPE, source=source)
        if not fresh.is_file() or fresh.is_symlink() or not pq.read_metadata(fresh).num_rows:
            raise RuntimeError(f"Exporter did not produce a clean tape for {day}")

        # Publish the exporter's bars as well. Otherwise a successful refresh
        # leaves stale charts, or a new day that is invisible to the catalog.
        bars = []
        for kind in market.BARS:
            staged = market.resolve(staged_clean, day, kind)
            if staged.is_file():
                if staged.is_symlink() or not pq.read_metadata(staged).num_rows:
                    raise RuntimeError(f"Invalid staged bars: {staged}")
                bars.append((staged, market.resolve(clean, day, kind, source="DERIVED.TRADES")))
        if bars and len(bars) != len(market.BARS):
            raise RuntimeError(f"Incomplete clean bars for {day}")

        # If the exporter links the book into clean/, point that link at the real
        # raw file, not at a temporary input that disappears on return.
        if market.resolve(staged_clean, day, market.BOOK).is_symlink():
            clean_book = market.resolve(clean, day, market.BOOK, source=market.parse(book).source)
            if not clean_book.exists():
                clean_book.symlink_to(os.path.relpath(book.resolve(), clean.resolve()))
        for staged, dest in bars:
            staged.replace(dest)
        fresh.replace(destination)


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Scan -> fetch float -> filter -> (optional) download, in one command.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--day", required=True, help="YYYY-MM-DD trading day (US/Eastern).")
    p.add_argument("--lookback-days", type=int, default=20)
    p.add_argument("--dataset", default="EQUS.SUMMARY")

    # Non-float filters
    p.add_argument("--min-price", type=float, default=1.0)
    p.add_argument("--max-price", type=float, default=20.0)
    p.add_argument("--min-change-pct", type=float, default=10.0)
    p.add_argument("--min-gap-pct", type=float, default=0.0)
    p.add_argument("--min-rel-vol", type=float, default=5.0)
    p.add_argument("--min-volume", type=int, default=1_000_000)
    p.add_argument("--min-dollar-vol", type=float, default=0.0)

    # Float
    p.add_argument("--float-csv", default=str(datapaths.FLOAT_CSV), help="Float cache (read + updated in place).")
    p.add_argument("--max-float", type=float, default=None, help="Max float in shares (e.g. 20000000). Omit to skip float filter.")
    p.add_argument("--keep-unknown-float", action="store_true", help="Keep symbols Yahoo has no float for.")
    p.add_argument("--max-float-fetch", type=int, default=200, help="Cap pre-candidates sent to Yahoo (bounds API calls).")
    p.add_argument("--refresh-float", action="store_true", help="Re-fetch float even for known symbols.")
    p.add_argument("--float-sleep", type=float, default=0.4)

    p.add_argument("--rank", default="change", choices=["change", "gap", "relvol", "score"])
    p.add_argument("--top-n", type=int, default=10)
    p.add_argument("--out-csv", default="", help="Candidate CSV (default <out-dir>/momentum_candidates.<day>.csv).")
    p.add_argument("--out-dir", default=str(datapaths.DATABENTO_OUT))
    p.add_argument("--estimate-cost", action="store_true")

    # API key
    p.add_argument("--api-key", default="", help="Databento key (env var is preferred).")
    p.add_argument("--api-key-file", default="", help="Path to a file containing the Databento key.")

    # Download
    p.add_argument("--download", action="store_true")
    p.add_argument("--start-time", default="07:00:00")
    p.add_argument("--end-time", default="10:30:00")
    p.add_argument("--tz", default="America/New_York")
    p.add_argument("--skip-trades", action="store_true")
    p.add_argument("--skip-ohlcv1s", action="store_true")
    p.add_argument("--skip-mbp10", action="store_true")
    p.add_argument("--overwrite", action="store_true")
    p.add_argument("--pairs-csv", default="", help="Optional (day,symbol) inventory CSV to append to.")
    p.add_argument("--skip-clean", action="store_true", help="Don't refresh <out-dir>/clean after downloading.")
    p.add_argument("--rctrader-dir", default=str(datapaths.rctrader_repo()),
                   help="RCTrader checkout providing tools/export_clean_tape.py (TRF phantom-print filter).")

    args = p.parse_args(argv)

    os.environ["DATABENTO_API_KEY"] = resolve_api_key(args)
    # Imported here, after arg parsing, so --help works without the paid vendor SDK installed.
    client = sm._require_databento().Historical()

    # --- Step 1: scan + metrics ---
    if args.estimate_cost:
        from datetime import date, timedelta
        target = date.fromisoformat(args.day)
        pad = int(args.lookback_days * 1.6) + 10
        try:
            cost = client.metadata.get_cost(
                dataset=args.dataset, symbols="ALL_SYMBOLS", schema="ohlcv-1d",
                start=(target - timedelta(days=pad)).isoformat(),
                end=(target + timedelta(days=1)).isoformat(),
            )
            print(f"[scan] estimated cost: ${cost:.4f}")
        except Exception as e:  # noqa: BLE001
            print(f"[scan] cost estimate unavailable: {type(e).__name__}: {e}")

    print(f"[scan] {args.dataset} daily bars for {args.day} (lookback {args.lookback_days}d)...")
    df = sm.fetch_daily_bars(client, day=args.day, lookback_days=args.lookback_days, dataset=args.dataset)
    res = sm.compute_metrics(df, day=args.day, lookback_days=args.lookback_days)
    print(f"[scan] universe with baseline: {len(res)} symbols")

    # --- Step 2: non-float pre-filter ---
    pre_filters = sm.MomentumFilters(
        min_price=args.min_price, max_price=args.max_price,
        min_change_pct=args.min_change_pct, min_gap_pct=args.min_gap_pct,
        min_rel_vol=args.min_rel_vol, min_volume=args.min_volume,
        min_dollar_vol=args.min_dollar_vol, max_float_shares=None,
    )
    pre = sm.apply_filters(res, pre_filters, float_df=None, keep_unknown_float=True)
    pre = sm.rank_candidates(pre, by=args.rank)
    print(f"[filter] pre-candidates (no float): {len(pre)}")

    # Bound how many we send to Yahoo.
    pre_capped = pre.head(args.max_float_fetch)
    pre_symbols = pre_capped["symbol"].astype(str).tolist()

    # --- Step 3: float (only when we actually need it) ---
    final = pre
    if args.max_float is not None and pre_symbols:
        float_df = fetch_float_for(
            pre_symbols, Path(args.float_csv),
            refresh=args.refresh_float, sleep=args.float_sleep,
        )
        full_filters = sm.MomentumFilters(
            min_price=args.min_price, max_price=args.max_price,
            min_change_pct=args.min_change_pct, min_gap_pct=args.min_gap_pct,
            min_rel_vol=args.min_rel_vol, min_volume=args.min_volume,
            min_dollar_vol=args.min_dollar_vol, max_float_shares=args.max_float,
        )
        final = sm.apply_filters(pre_capped, full_filters, float_df=float_df,
                                 keep_unknown_float=args.keep_unknown_float)
        final = sm.rank_candidates(final, by=args.rank)
        print(f"[filter] after low-float cut (<= {int(args.max_float):,}): {len(final)}")
    elif args.max_float is not None:
        print("[float] no pre-candidates; skipping float fetch.")

    if args.top_n and args.top_n > 0:
        final = final.head(args.top_n)

    # --- Step 4: write candidates ---
    out_csv = Path(args.out_csv) if args.out_csv else Path(args.out_dir) / f"momentum_candidates.{args.day}.csv"
    sm.write_candidates_csv(final, out_csv, args.day)
    print(f"[out] wrote {len(final)} candidates -> {out_csv}")
    if not final.empty:
        cols = [c for c in ("symbol", "close", "change_pct", "gap_pct", "rel_vol", "volume", "float_shares") if c in final.columns]
        with pd.option_context("display.max_rows", 60, "display.width", 160):
            print(final[cols].to_string(index=False))

    symbols = final["symbol"].astype(str).tolist()

    # --- Step 5: download ---
    if args.download:
        if not symbols:
            print("[download] nothing matched; skipping.")
            return 0
        window = sm.SessionWindow(start_time=args.start_time, end_time=args.end_time, tz=args.tz)
        print(f"\n[download] {len(symbols)} symbols {args.start_time}-{args.end_time} {args.tz}: {symbols}")
        sm.download_day(
            day=args.day, symbols=symbols, out_dir=args.out_dir, window=window,
            download_trades=not args.skip_trades, download_ohlcv1s=not args.skip_ohlcv1s,
            download_mbp10=not args.skip_mbp10, overwrite=args.overwrite,
        )
        if args.pairs_csv:
            sm.append_pairs_csv(Path(args.pairs_csv), args.day, symbols)
            print(f"[download] updated inventory: {args.pairs_csv}")
        if not args.skip_clean:
            export_clean_tape(Path(args.out_dir), args.day, Path(args.rctrader_dir))
    else:
        print("\n(Re-run with --download to fetch intraday data for these candidates.)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
