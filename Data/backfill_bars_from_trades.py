"""
Data/backfill_bars_from_trades.py

Make every day that rcbot can replay also openable in the Simulator.

rcbot needs a daily depth book and trade tape, while `Simulator/DataCatalog.py` additionally requires an
`ohlcv-*` parquet and silently drops any day without one. Downloads made with
`redownload_mbp10_ohlcv_skip_trades.sh` and friends have left days with depth and tape but no
bars, so the corpus rcbot reports and the sessions the dropdown offers have drifted apart.

This aggregates the existing tape into `ohlcv-1s` and then reuses the downloader's own resampler
for 10s/1m/5m. No API key, no network, no extra Databento spend.

    python Data/backfill_bars_from_trades.py --dry-run
    python Data/backfill_bars_from_trades.py
    python Data/backfill_bars_from_trades.py --days 2026-02-04 2026-02-05
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files as market  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent))

from download_day_databento import (  # noqa: E402
    build_10s_bars_from_ohlcv_1s,
    build_1m_bars_from_ohlcv_1s,
    build_5m_bars_from_ohlcv_1s,
    build_ohlcv_1s_from_trades,
)

DEFAULT_OUT_DIR = datapaths.DATABENTO_OUT
_DERIVED = (("10s", build_10s_bars_from_ohlcv_1s), ("1m", build_1m_bars_from_ohlcv_1s), ("5m", build_5m_bars_from_ohlcv_1s))


def replayable_days(out_dir: Path) -> list[str]:
    """Days rcbot can replay: tape plus depth. Mirrors rcbot/sources/replay.py:catalog."""
    return [
        day for day, _, _ in market.discover(out_dir, market.TAPE)
        if market.resolve(out_dir, day, market.BOOK).is_file()
    ]


def missing_bars(out_dir: Path, day: str) -> list[str]:
    """Which of the four timeframes the Simulator would not find for this day."""
    return [
        tf
        for tf in ("1s", "10s", "1m", "5m")
        if not market.resolve(out_dir, day, f"ohlcv-{tf}").is_file()
    ]


def backfill_day(out_dir: Path, day: str, *, force: bool = False) -> list[str]:
    """Build whichever bar files are absent for `day`. Returns the timeframes written."""
    trades = market.resolve(out_dir, day, market.TAPE)
    if not trades.exists():
        raise FileNotFoundError(trades)

    # Validate every write before --force can replace any part of the day.
    missing = missing_bars(out_dir, day)
    build_1s = force or "1s" in missing
    source = "DERIVED.TRADES" if build_1s else None
    ohlcv_1s = market.resolve(out_dir, day, "ohlcv-1s", source=source)
    rollup_source = source or market.parse(ohlcv_1s).source or "DERIVED.BARS"
    targets = [
        (tf, builder, market.resolve(out_dir, day, f"ohlcv-{tf}", source=rollup_source))
        for tf, builder in _DERIVED if force or tf in missing
    ]

    written: list[str] = []
    if build_1s:
        build_ohlcv_1s_from_trades(trades, ohlcv_1s)
        written.append("1s")

    for tf, builder, dst in targets:
        builder(ohlcv_1s, dst)
        written.append(tf)
    return written


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Databento output directory")
    ap.add_argument("--days", nargs="*", help="Only these days (default: every replayable day missing bars)")
    ap.add_argument("--force", action="store_true", help="Rebuild bars even where a file already exists")
    ap.add_argument("--dry-run", action="store_true", help="Report what would be built and exit")
    args = ap.parse_args()

    out_dir: Path = args.out_dir
    if not out_dir.is_dir():
        print(f"No such directory: {out_dir}", file=sys.stderr)
        return 2

    candidates = args.days or replayable_days(out_dir)
    todo = [(d, missing_bars(out_dir, d)) for d in candidates]
    if not args.force:
        todo = [(d, tfs) for d, tfs in todo if tfs]

    if not todo:
        print(f"Every replayable day in {out_dir} already has bars.")
        return 0

    print(f"{len(todo)} day(s) missing bars in {out_dir}:")
    for day, tfs in todo:
        print(f"  {day}  missing: {', '.join(tfs) or '(none)'}")
    if args.dry_run:
        return 0

    failed: list[tuple[str, str]] = []
    for day, _ in todo:
        try:
            written = backfill_day(out_dir, day, force=args.force)
        except Exception as exc:
            # One unreadable tape should not abandon the other thirty days.
            print(f"  {day}: FAILED: {exc}", file=sys.stderr)
            failed.append((day, str(exc)))
            continue
        print(f"  {day}: wrote {', '.join(written)}")

    print(f"\nDone: {len(todo) - len(failed)} day(s) built, {len(failed)} failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
