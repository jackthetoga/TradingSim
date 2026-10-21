#!/usr/bin/env python3
"""
Data/scan_momentum.py

Automatically find Ross Cameron / Warrior Trading "Gap & Go" momentum candidates for a
given trading day, then (optionally) download intraday data for the top names using the
existing `download_day_databento.py` pipeline.

How it works
------------
1. Pull DAILY bars (`ohlcv-1d`) for the ENTIRE US equities universe (`symbols="ALL_SYMBOLS"`)
   over [target_day - lookback, target_day] in a single Databento request. We use
   `EQUS.SUMMARY` by default because it carries consolidated 100% daily volume + true OHLC.
2. For every symbol compute the metrics Ross's scanner keys on:
     - price (day close)
     - gap %      = (day open  - prior close) / prior close
     - change %   = (day close - prior close) / prior close
     - rel volume = day volume / average volume over the lookback window
     - dollar volume
3. Apply the momentum filters (price band, % change, relative volume, min volume, ...).
4. (Optional) join an external `float.csv` you supply to add a low-float filter -- the one
   Ross criterion that does not exist in Databento.
5. Rank the survivors and write `momentum_candidates.<day>.csv`.
6. (Optional, --download) feed the top-N symbols into `download_day(...)` for the intraday
   momentum window (default 07:00-10:30 ET, matching the repo README).

Float is NOT in Databento. Supply it yourself via --float-csv (see --help) if you want the
low-float filter; otherwise price + %change + relative-volume already surfaces most low-float
runners.

Examples
--------
# Scan one day (no download), default Ross-style thresholds:
DATABENTO_API_KEY=... python Data/scan_momentum.py --day 2026-01-05

# Scan + low-float filter + auto-download the top 5 names:
DATABENTO_API_KEY=... python Data/scan_momentum.py --day 2026-01-05 \
    --float-csv Data/float.csv --max-float 20000000 \
    --download --top-n 5 --out-dir databento_out
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
from typing import Optional, Sequence

import pandas as pd

# Reuse the existing downloader (same directory).
sys.path.insert(0, str(Path(__file__).resolve().parent))
from download_day_databento import SessionWindow, download_day  # noqa: E402


def _require_databento():
    """
    Import the databento SDK on demand.

    Kept out of module scope so the pure scanning/filtering/ranking functions can be imported and
    tested (and reused by run_pipeline.py) without the paid vendor SDK installed.
    """
    import databento as db  # noqa: PLC0415 - deliberately deferred; see docstring
    return db


# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class MomentumFilters:
    """Ross Cameron 'Gap & Go' style screen thresholds (all tunable via CLI)."""

    min_price: float = 1.0          # he focuses on cheap, but avoids sub-$1 illiquid junk
    max_price: float = 20.0         # core small-cap momentum band ($2-$10 typical)
    min_change_pct: float = 10.0    # day close vs prior close
    min_gap_pct: float = 0.0        # day open vs prior close (0 = ignore gap direction)
    min_rel_vol: float = 5.0        # day volume vs lookback average volume
    min_volume: int = 1_000_000     # absolute liquidity floor
    min_dollar_vol: float = 0.0     # price * volume floor (0 = ignore)
    max_float_shares: Optional[float] = None  # requires --float-csv


# ---------------------------------------------------------------------------
# Databento daily scan
# ---------------------------------------------------------------------------
def fetch_daily_bars(
    client: db.Historical,
    *,
    day: str,
    lookback_days: int,
    dataset: str,
) -> pd.DataFrame:
    """
    Fetch daily OHLCV for the full universe over a window that comfortably contains
    `lookback_days` trading days before `day` (we pad for weekends/holidays).

    Daily bars are stamped at the START of the bar interval, i.e. 00:00 UTC of the
    session date, so the UTC date of `ts_event` is the trading day.
    """
    target = date.fromisoformat(day)
    # Pad calendar days: ~lookback*1.6 covers weekends, +10 for holidays/long gaps.
    pad = int(lookback_days * 1.6) + 10
    start = (target - timedelta(days=pad)).isoformat()
    end_excl = (target + timedelta(days=1)).isoformat()  # end is exclusive

    data = client.timeseries.get_range(
        dataset=dataset,
        schema="ohlcv-1d",
        symbols="ALL_SYMBOLS",
        start=start,
        end=end_excl,
    )
    # ALL_SYMBOLS responses carry NO embedded instrument_id->symbol mappings in the DBN
    # metadata (explicit-symbol requests do), so `to_df(map_symbols=True)` silently yields an
    # all-null `symbol` column. Every groupby/join downstream then runs on NaN keys and every
    # momentum metric comes out NaN — the scanner returns zero candidates on any day with any
    # thresholds, which is how the first Tier-2 run burned 30 scans finding nothing.
    # `request_symbology` is a metadata API call (not billed data); inserting it makes the
    # mapping work exactly as it does for explicit-symbol requests.
    if not data.mappings:
        data.insert_symbology_json(data.request_symbology(client))
    df = data.to_df(price_type="float")
    if df.empty:
        raise RuntimeError(
            f"No daily bars returned for {dataset} over [{start}, {end_excl}). "
            "Check the dataset id and that the day is a trading day."
        )

    df = df.reset_index()
    if "ts_event" not in df.columns:
        raise RuntimeError(f"Expected 'ts_event' in daily bars. Got: {list(df.columns)}")
    if "symbol" not in df.columns:
        raise RuntimeError(
            "Daily bars are missing a 'symbol' column (symbol mapping failed). "
            f"Got: {list(df.columns)}"
        )
    if df["symbol"].isna().all():
        # Fail loudly rather than scan a frame whose per-symbol joins can only produce NaN.
        raise RuntimeError(
            "Daily bars have an all-null 'symbol' column: instrument_id->symbol mapping "
            "failed even after requesting symbology. Do not trust a 0-candidate result."
        )

    ts = pd.to_datetime(df["ts_event"], utc=True)
    df["session_date"] = ts.dt.tz_convert("UTC").dt.date
    return df


def compute_metrics(df: pd.DataFrame, *, day: str, lookback_days: int) -> pd.DataFrame:
    """
    Build one row per symbol for the target day with momentum metrics relative to its
    own lookback history.
    """
    target_d = date.fromisoformat(day)

    target = df[df["session_date"] == target_d].copy()
    if target.empty:
        avail = sorted({d for d in df["session_date"].unique()})
        raise RuntimeError(
            f"No daily bars on target day {day}. Is it a trading day? "
            f"Nearby dates available: {avail[-5:]}"
        )
    target = target.set_index("symbol")

    hist = df[df["session_date"] < target_d].sort_values(["symbol", "session_date"])
    # Average volume over the most recent `lookback_days` trading days per symbol.
    hist_n = hist.groupby("symbol", sort=False).tail(lookback_days)
    avg_vol = hist_n.groupby("symbol")["volume"].mean().rename("avg_vol")
    prior_close = hist.groupby("symbol")["close"].last().rename("prior_close")

    res = target.join(avg_vol).join(prior_close)

    # Metrics (guard against div-by-zero -> NaN, which fails the >= filters cleanly).
    # float("nan"), not pd.NA: pd.NA infects the arithmetic into object-dtype columns, and
    # object columns crash numpy ufuncs downstream (rank_candidates' log1p) and silently
    # disable vectorised comparisons.
    nan = float("nan")
    pc = res["prior_close"].astype(float).replace(0, nan)
    res["gap_pct"] = (res["open"] - pc) / pc * 100.0
    res["change_pct"] = (res["close"] - pc) / pc * 100.0
    res["intraday_pct"] = (res["high"] - res["open"]) / res["open"].astype(float).replace(0, nan) * 100.0
    res["rel_vol"] = res["volume"] / res["avg_vol"].astype(float).replace(0, nan)
    res["dollar_vol"] = res["close"] * res["volume"]

    return res.reset_index()


# ---------------------------------------------------------------------------
# Float join (optional, user-supplied)
# ---------------------------------------------------------------------------
def load_float_csv(path: Path) -> pd.DataFrame:
    """
    Load a user-supplied float file. Accepts flexible column names:
      - symbol column:  symbol | ticker | sym
      - float column:   float_shares | float | shares_float | public_float

    Float values may be given as raw shares (e.g. 8500000) or in millions (e.g. 8.5). Units are
    detected per file, not per row: scaling individual small rows would silently inflate genuine
    nano-cap floats (a real 50,000-share float would become 50 billion) and drop exactly the
    low-float names this scanner exists to surface. Data/fetch_float.py always writes raw shares.
    """
    raw = pd.read_csv(path)
    cols = {c.lower().strip(): c for c in raw.columns}

    sym_col = next((cols[c] for c in ("symbol", "ticker", "sym") if c in cols), None)
    flt_col = next(
        (cols[c] for c in ("float_shares", "float", "shares_float", "public_float") if c in cols),
        None,
    )
    if sym_col is None or flt_col is None:
        raise ValueError(
            f"{path} must have a symbol column (symbol/ticker) and a float column "
            f"(float_shares/float). Found columns: {list(raw.columns)}"
        )

    out = pd.DataFrame(
        {
            "symbol": raw[sym_col].astype(str).str.strip().str.upper(),
            "float_shares": pd.to_numeric(raw[flt_col], errors="coerce"),
        }
    ).dropna(subset=["float_shares"])

    out = out[out["float_shares"] > 0]

    # Whole-file unit detection: only treat the column as millions when *every* value is too small
    # to be a plausible share count.
    if not out.empty and out["float_shares"].max() < 100_000:
        print(
            f"[float] {path}: all {len(out)} values < 100,000; interpreting column as millions "
            f"of shares and scaling by 1e6.",
            file=sys.stderr,
        )
        out["float_shares"] = out["float_shares"] * 1_000_000

    return out.drop_duplicates(subset=["symbol"], keep="first")


def apply_filters(
    res: pd.DataFrame,
    f: MomentumFilters,
    *,
    float_df: Optional[pd.DataFrame],
    keep_unknown_float: bool,
) -> pd.DataFrame:
    if float_df is not None:
        # A prior no-float pass (run_pipeline stage 2) leaves an all-NA float_shares placeholder.
        # Merging on top of it yields float_shares_x/_y and no float_shares at all, so drop it first.
        res = res.drop(columns=["float_shares"], errors="ignore").merge(
            float_df[["symbol", "float_shares"]], on="symbol", how="left"
        )
    else:
        res = res.copy()
        if "float_shares" not in res.columns:
            res["float_shares"] = pd.NA

    mask = (
        (res["close"] >= f.min_price)
        & (res["close"] <= f.max_price)
        & (res["change_pct"] >= f.min_change_pct)
        & (res["gap_pct"] >= f.min_gap_pct)
        & (res["rel_vol"] >= f.min_rel_vol)
        & (res["volume"] >= f.min_volume)
        & (res["dollar_vol"] >= f.min_dollar_vol)
    )

    if f.max_float_shares is not None:
        # Coerce first: an all-NA placeholder column is object dtype and won't compare numerically.
        floats = pd.to_numeric(res["float_shares"], errors="coerce")
        within = floats <= f.max_float_shares
        if keep_unknown_float:
            within = within | floats.isna()
        mask = mask & within

    return res[mask.fillna(False)].copy()


def rank_candidates(res: pd.DataFrame, *, by: str) -> pd.DataFrame:
    if by == "change":
        key = res["change_pct"]
    elif by == "gap":
        key = res["gap_pct"]
    elif by == "relvol":
        key = res["rel_vol"]
    elif by == "score":
        # Composite: reward big % moves AND high participation.
        import numpy as np

        key = res["change_pct"] * np.log1p(res["rel_vol"].clip(lower=0))
    else:
        raise ValueError(f"Unknown --rank {by!r}")
    res = res.assign(_rank_key=key).sort_values("_rank_key", ascending=False)
    return res.drop(columns="_rank_key")


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------
OUT_COLUMNS = [
    "symbol",
    "close",
    "change_pct",
    "gap_pct",
    "intraday_pct",
    "rel_vol",
    "volume",
    "avg_vol",
    "dollar_vol",
    "prior_close",
    "open",
    "high",
    "low",
    "float_shares",
]


def write_candidates_csv(res: pd.DataFrame, out_path: Path, day: str) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    cols = [c for c in OUT_COLUMNS if c in res.columns]
    out = res[cols].copy()
    out.insert(0, "day", day)
    # Round float metrics for readability without touching volume/shares.
    # Guard on len: an all-filtered day yields object-dtype empty columns, which .round rejects.
    if len(out):
        for c in ("close", "change_pct", "gap_pct", "intraday_pct", "rel_vol", "dollar_vol",
                  "prior_close", "open", "high", "low"):
            if c in out.columns:
                out[c] = out[c].round(4)
    out.to_csv(out_path, index=False)


def append_pairs_csv(pairs_csv: Path, day: str, symbols: Sequence[str]) -> None:
    """Append (day, symbol) rows, mirroring Data/downloaded_pairs.*.csv, de-duplicated."""
    existing: set[tuple[str, str]] = set()
    if pairs_csv.exists():
        with pairs_csv.open() as fh:
            r = csv.reader(fh)
            header = next(r, None)
            for row in r:
                if len(row) >= 2:
                    existing.add((row[0], row[1]))
    pairs_csv.parent.mkdir(parents=True, exist_ok=True)
    write_header = not pairs_csv.exists()
    with pairs_csv.open("a", newline="") as fh:
        w = csv.writer(fh)
        if write_header:
            w.writerow(["day", "symbol"])
        for s in symbols:
            if (day, s) not in existing:
                w.writerow([day, s])
                existing.add((day, s))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Find Ross Cameron momentum candidates for a day and optionally download them.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--day", required=True, help="YYYY-MM-DD trading day to scan (US/Eastern).")
    p.add_argument("--lookback-days", type=int, default=20, help="Trading days for avg-volume baseline.")
    p.add_argument("--dataset", default="EQUS.SUMMARY", help="Databento dataset for the daily scan.")

    # Filters
    p.add_argument("--min-price", type=float, default=1.0)
    p.add_argument("--max-price", type=float, default=20.0)
    p.add_argument("--min-change-pct", type=float, default=10.0, help="Day close vs prior close.")
    p.add_argument("--min-gap-pct", type=float, default=0.0, help="Day open vs prior close.")
    p.add_argument("--min-rel-vol", type=float, default=5.0)
    p.add_argument("--min-volume", type=int, default=1_000_000)
    p.add_argument("--min-dollar-vol", type=float, default=0.0)

    # Float (optional)
    p.add_argument("--float-csv", default="", help="Optional CSV with columns symbol,float_shares.")
    p.add_argument("--max-float", type=float, default=None, help="Max float in shares (e.g. 20000000).")
    p.add_argument(
        "--keep-unknown-float",
        action="store_true",
        help="When filtering by float, keep symbols missing from --float-csv (default: drop them).",
    )

    p.add_argument("--rank", default="change", choices=["change", "gap", "relvol", "score"])
    p.add_argument("--top-n", type=int, default=10, help="How many candidates to keep / download.")
    p.add_argument("--out-csv", default="", help="Candidate CSV path (default: <out-dir>/momentum_candidates.<day>.csv).")
    p.add_argument("--out-dir", default=str(datapaths.DATABENTO_OUT), help="Where intraday parquet is written.")
    p.add_argument("--estimate-cost", action="store_true", help="Print Databento cost estimate for the scan request.")

    # Download orchestration
    p.add_argument("--download", action="store_true", help="Download intraday data for the top-N candidates.")
    p.add_argument("--start-time", default="07:00:00", help="Intraday window start (in --tz).")
    p.add_argument("--end-time", default="10:30:00", help="Intraday window end (in --tz).")
    p.add_argument("--tz", default="America/New_York")
    p.add_argument("--skip-trades", action="store_true")
    p.add_argument("--skip-ohlcv1s", action="store_true")
    p.add_argument("--skip-mbp10", action="store_true", help="Skip L2 depth download (saves credits).")
    p.add_argument("--overwrite", action="store_true")
    p.add_argument("--pairs-csv", default="", help="Optional: append (day,symbol) to this inventory CSV.")

    args = p.parse_args(argv)

    if not os.environ.get("DATABENTO_API_KEY"):
        raise SystemExit(
            "DATABENTO_API_KEY is not set. Export it first, e.g. `export DATABENTO_API_KEY=...`"
        )

    filters = MomentumFilters(
        min_price=args.min_price,
        max_price=args.max_price,
        min_change_pct=args.min_change_pct,
        min_gap_pct=args.min_gap_pct,
        min_rel_vol=args.min_rel_vol,
        min_volume=args.min_volume,
        min_dollar_vol=args.min_dollar_vol,
        max_float_shares=args.max_float,
    )

    float_df = None
    if args.float_csv:
        float_df = load_float_csv(Path(args.float_csv))
        print(f"Loaded float for {len(float_df)} symbols from {args.float_csv}")
    elif args.max_float is not None:
        print("WARNING: --max-float given without --float-csv; float filter will be ignored.")

    client = _require_databento().Historical()

    target = date.fromisoformat(args.day)
    pad = int(args.lookback_days * 1.6) + 10
    scan_start = (target - timedelta(days=pad)).isoformat()
    scan_end = (target + timedelta(days=1)).isoformat()

    if args.estimate_cost:
        try:
            cost = client.metadata.get_cost(
                dataset=args.dataset,
                symbols="ALL_SYMBOLS",
                schema="ohlcv-1d",
                start=scan_start,
                end=scan_end,
            )
            print(f"Estimated scan cost ({args.dataset} ohlcv-1d ALL_SYMBOLS "
                  f"[{scan_start}..{scan_end})): ${cost:.4f}")
        except Exception as e:  # noqa: BLE001 - cost estimate is best-effort
            print(f"Cost estimate unavailable: {type(e).__name__}: {e}")

    print(f"Scanning {args.dataset} daily bars for {args.day} (lookback {args.lookback_days}d)...")
    df = fetch_daily_bars(client, day=args.day, lookback_days=args.lookback_days, dataset=args.dataset)
    res = compute_metrics(df, day=args.day, lookback_days=args.lookback_days)
    # Count symbols whose baseline actually joined; len(res) alone reported 12k "with baseline"
    # while every prior_close was NaN (the all-null-symbol failure this scanner shipped with).
    with_base = int(res["prior_close"].notna().sum())
    print(f"Universe: {len(res)} symbols on {args.day}, {with_base} with prior-day baseline")
    if with_base == 0:
        raise RuntimeError(
            "No symbol has a prior-day baseline — the history join is broken (all metrics "
            "would be NaN and every candidate filtered). Aborting instead of writing 0 rows."
        )

    res = apply_filters(res, filters, float_df=float_df, keep_unknown_float=args.keep_unknown_float)
    res = rank_candidates(res, by=args.rank)
    print(f"Candidates after filters: {len(res)}")

    if args.top_n is not None and args.top_n > 0:
        res = res.head(args.top_n)

    out_csv = Path(args.out_csv) if args.out_csv else Path(args.out_dir) / f"momentum_candidates.{args.day}.csv"
    write_candidates_csv(res, out_csv, args.day)
    print(f"Wrote {len(res)} candidates -> {out_csv}")

    # Pretty console preview.
    if not res.empty:
        preview_cols = [c for c in ("symbol", "close", "change_pct", "gap_pct", "rel_vol", "volume", "float_shares") if c in res.columns]
        with pd.option_context("display.max_rows", 50, "display.width", 160):
            print(res[preview_cols].to_string(index=False))

    symbols = res["symbol"].astype(str).tolist()

    if args.download:
        if not symbols:
            print("No candidates matched the filters; nothing to download.")
            return 0
        window = SessionWindow(start_time=args.start_time, end_time=args.end_time, tz=args.tz)
        print(f"\nDownloading intraday data for {len(symbols)} symbols "
              f"({args.start_time}-{args.end_time} {args.tz}): {symbols}")
        download_day(
            day=args.day,
            symbols=symbols,
            out_dir=args.out_dir,
            window=window,
            download_trades=not args.skip_trades,
            download_ohlcv1s=not args.skip_ohlcv1s,
            download_mbp10=not args.skip_mbp10,
            overwrite=args.overwrite,
        )
        if args.pairs_csv:
            append_pairs_csv(Path(args.pairs_csv), args.day, symbols)
            print(f"Updated inventory: {args.pairs_csv}")
    else:
        print("\n(Re-run with --download to fetch intraday data for these candidates.)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
