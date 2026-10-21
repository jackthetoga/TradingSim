#!/usr/bin/env python3
"""
Data/download_news.py

Download a day of *breaking news / press releases* for one or more symbols and write a
simulator-compatible parquet that the replay UI can align to the playhead.

Why this exists
---------------
The simulator already replays Databento market microstructure (L2 book, tape, OHLCV) for a
single symbol/day. Momentum traders also want to see the *catalyst* — the headline that moved
the stock — appear at the exact moment it crossed the wire. This script produces that data.

Output
------
Writes `<out-dir>/news.<DAY>.parquet` with one row per (article, symbol) and columns:
    ts_event : timestamp[ns, tz=UTC]   -- when the article was published (wire time)
    symbol   : string                  -- ticker the headline is tagged to
    headline : string                  -- title
    body     : string                  -- full text / teaser (may be empty)
    source   : string                  -- publisher / channel
    url      : string                  -- link to the article
    id       : string                  -- provider article id (dedupe key)

The simulator reads this with `filters=[("symbol","=",SYM)]`, so multi-ticker articles are
exploded into one row per requested symbol (same convention as the Databento parquet files).

Providers
---------
Recommended source: **Polygon.io / Massive** (`/v2/reference/news`). It resells the Benzinga
feed, returns ISO-8601 `published_utc` timestamps with per-ticker tagging, has a multi-year
historical archive, and works on the free tier — a good fit for replaying small-cap catalysts.

  --provider polygon    Polygon.io /v2/reference/news        (env POLYGON_API_KEY)
  --provider benzinga   Benzinga Newsfeed API v2             (env BENZINGA_API_KEY)
  --provider sample     Synthetic headlines, no key required (for testing the UI immediately)

API keys are read from --api-key, then the provider env var, then a key file
(Data/.polygon_key or Data/.benzinga_key), mirroring run_pipeline.py's key resolution.

Examples
--------
    # Try it right now with no API key (synthetic catalysts spread across the session):
    python Data/download_news.py --day 2026-01-05 --symbols MNTS --provider sample

    # Real headlines via Polygon (resells Benzinga):
    export POLYGON_API_KEY=...
    python Data/download_news.py --day 2026-01-05 --symbols MNTS CYN --provider polygon
"""

from __future__ import annotations

import argparse
import json
import os
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
from typing import Any, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
UTC = timezone.utc


@dataclass
class NewsItem:
    ts_ns: int          # UTC epoch ns
    symbol: str
    headline: str
    body: str
    source: str
    url: str
    id: str


# --------------------------------------------------------------------------------------
# Time helpers
# --------------------------------------------------------------------------------------
def _et_to_utc(day: str, hhmmss: str, tz_name: str) -> datetime:
    tz = ZoneInfo(tz_name)
    local = datetime.fromisoformat(f"{day}T{hhmmss}").replace(tzinfo=tz)
    return local.astimezone(UTC)


def _dt_to_ns(dt: datetime) -> int:
    """
    Exact UTC epoch nanoseconds for an aware datetime.

    Avoids `int(dt.timestamp() * 1e9)`, which routes through a float and perturbs the low-order
    nanoseconds -- enough to reorder news against market events at the same wire timestamp.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta = dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _parse_iso_to_ns(s: str) -> Optional[int]:
    """Parse a provider timestamp (ISO 8601 / RFC 3339, possibly with 'Z') into UTC epoch ns."""
    if not s:
        return None
    txt = str(s).strip()
    try:
        if txt.endswith("Z"):
            txt = txt[:-1] + "+00:00"
        dt = datetime.fromisoformat(txt)
    except ValueError:
        # Benzinga "created" can look like 'Mon, 05 Jan 2026 09:31:00 -0400'
        for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%Y-%m-%dT%H:%M:%S%z"):
            try:
                dt = datetime.strptime(txt, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    return _dt_to_ns(dt)


# --------------------------------------------------------------------------------------
# API key resolution
# --------------------------------------------------------------------------------------
def resolve_api_key(provider: str, cli_key: str) -> str:
    if cli_key:
        return cli_key.strip()

    env_name = {"polygon": "POLYGON_API_KEY", "benzinga": "BENZINGA_API_KEY"}.get(provider, "")
    if env_name and os.environ.get(env_name):
        return os.environ[env_name].strip()

    key_file = {
        "polygon": PROJECT_ROOT / "Data" / ".polygon_key",
        "benzinga": PROJECT_ROOT / "Data" / ".benzinga_key",
    }.get(provider)
    if key_file and key_file.exists():
        for line in key_file.read_text().splitlines():
            if line.strip():
                return line.strip()

    raise SystemExit(
        f"No API key for provider={provider!r}. Provide one of:\n"
        f"  export {env_name}=...   (recommended)\n"
        f"  --api-key ...\n"
        f"  put the key in {key_file}\n"
        f"Or use --provider sample to generate synthetic news without a key."
    )


def _http_get_json(url: str, *, timeout: float = 30.0) -> Dict[str, Any]:
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "TradingSim/news"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - trusted vendor URLs
        return json.loads(resp.read().decode("utf-8"))


# --------------------------------------------------------------------------------------
# Providers
# --------------------------------------------------------------------------------------
def fetch_polygon(
    *, api_key: str, symbols: Sequence[str], start: datetime, end: datetime, limit: int = 1000
) -> List[NewsItem]:
    """Polygon.io /v2/reference/news. Tickers are queried one at a time (clean per-symbol tagging)."""
    base = "https://api.polygon.io/v2/reference/news"
    wanted = {s.upper() for s in symbols}
    out: List[NewsItem] = []

    for sym in sorted(wanted):
        params = {
            "ticker": sym,
            "published_utc.gte": start.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "published_utc.lte": end.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "order": "asc",
            "sort": "published_utc",
            "limit": str(min(int(limit), 1000)),
            "apiKey": api_key,
        }
        url = f"{base}?{urllib.parse.urlencode(params)}"
        pages = 0
        while url and pages < 20:
            data = _http_get_json(url)
            for r in data.get("results", []) or []:
                ts_ns = _parse_iso_to_ns(r.get("published_utc", ""))
                if ts_ns is None:
                    continue
                pub = r.get("publisher") or {}
                out.append(
                    NewsItem(
                        ts_ns=ts_ns,
                        symbol=sym,
                        headline=str(r.get("title") or "").strip(),
                        body=str(r.get("description") or "").strip(),
                        source=str(pub.get("name") or "Polygon").strip(),
                        url=str(r.get("article_url") or "").strip(),
                        id=str(r.get("id") or ""),
                    )
                )
            nxt = data.get("next_url")
            url = f"{nxt}&apiKey={api_key}" if nxt else None
            pages += 1
            time.sleep(0.2)  # be gentle with rate limits
    return out


def fetch_benzinga(
    *, api_key: str, symbols: Sequence[str], start: datetime, end: datetime, page_size: int = 100
) -> List[NewsItem]:
    """Benzinga Newsfeed API v2 (full text). One request per day range, paginated."""
    base = "https://api.benzinga.com/api/v2/news"
    wanted = {s.upper() for s in symbols}
    start_et = start.astimezone(ZoneInfo("America/New_York"))
    end_et = end.astimezone(ZoneInfo("America/New_York"))
    out: List[NewsItem] = []
    start_ns, end_ns = _dt_to_ns(start), _dt_to_ns(end)
    dropped_untagged = 0
    page = 0
    while page < 50:
        params = {
            "token": api_key,
            "tickers": ",".join(sorted(wanted)),
            "dateFrom": start_et.strftime("%Y-%m-%d"),
            "dateTo": end_et.strftime("%Y-%m-%d"),
            "displayOutput": "full",
            "pageSize": str(page_size),
            "page": str(page),
        }
        url = f"{base}?{urllib.parse.urlencode(params)}"
        rows = _http_get_json(url)
        if not isinstance(rows, list) or not rows:
            break
        for r in rows:
            ts_ns = _parse_iso_to_ns(r.get("created") or r.get("updated") or "")
            if ts_ns is None or ts_ns < start_ns or ts_ns > end_ns:
                continue
            stocks = [str(s.get("name", "")).upper() for s in (r.get("stocks") or [])]
            channels = ", ".join(str(c.get("name", "")) for c in (r.get("channels") or []))
            tagged = [s for s in stocks if s in wanted]
            if not tagged:
                # Never fan an untagged article out across every requested symbol: that fabricates
                # a catalyst on tickers the headline was not about, which is exactly the signal the
                # replay is meant to reproduce faithfully. Only a single-symbol request is
                # unambiguous enough to attribute.
                if len(wanted) == 1:
                    tagged = sorted(wanted)
                else:
                    dropped_untagged += 1
                    continue
            for sym in tagged:
                out.append(
                    NewsItem(
                        ts_ns=ts_ns,
                        symbol=sym,
                        headline=str(r.get("title") or "").strip(),
                        body=str(r.get("body") or r.get("teaser") or "").strip(),
                        source=("Benzinga" + (f" / {channels}" if channels else "")),
                        url=str(r.get("url") or "").strip(),
                        id=str(r.get("id") or ""),
                    )
                )
        page += 1
        time.sleep(0.2)
    if dropped_untagged:
        print(f"[news] skipped {dropped_untagged} article(s) with no ticker tag matching {sorted(wanted)}")
    return out


def fetch_sample(*, symbols: Sequence[str], start: datetime, end: datetime) -> List[NewsItem]:
    """Synthetic catalysts spread across the window so the UI can be tested without an API key."""
    templates = [
        ("{sym} Announces Pricing of Public Offering", "The company priced an underwritten public offering of common stock.", "PR Newswire"),
        ("{sym} Reports Positive Topline Phase 2 Results", "Primary endpoint met with statistical significance; shares active premarket.", "GlobeNewswire"),
        ("Why Is {sym} Stock Moving Higher Today?", "Traders cite the morning press release and elevated relative volume.", "Benzinga / WIIM"),
        ("{sym} Receives FDA Clearance for Lead Product", "Regulatory clearance opens the path to commercialization.", "Business Wire"),
        ("{sym} Halted: News Pending", "Trading halted for news dissemination (T1).", "Exchange"),
        ("{sym} Resumes Trading After Volatility Halt", "Trading has resumed following a limit up/limit down halt.", "Exchange"),
    ]
    span_s = max(1, int((end - start).total_seconds()))
    out: List[NewsItem] = []
    for sym in sorted({s.upper() for s in symbols}):
        n = len(templates)
        for i, (title, body, src) in enumerate(templates):
            # Spread headlines across the window (front-loaded toward the open).
            frac = (i + 1) / (n + 1)
            ts = start + timedelta(seconds=span_s * frac * 0.6)
            out.append(
                NewsItem(
                    ts_ns=_dt_to_ns(ts),
                    symbol=sym,
                    headline=title.format(sym=sym),
                    body=body,
                    source=src,
                    url="",
                    id=f"sample-{sym}-{i}",
                )
            )
    return out


# --------------------------------------------------------------------------------------
# Writer
# --------------------------------------------------------------------------------------
def write_news_parquet(
    items: List[NewsItem],
    out_path: Path,
    *,
    overwrite: bool,
    symbols: Optional[Sequence[str]] = None,
) -> Path:
    """
    Write/merge news rows for a day.

    One file holds every symbol for the session, so `overwrite` replaces only the rows for the
    symbols just fetched (`symbols`, defaulting to those present in `items`) rather than discarding
    other tickers' catalysts collected by earlier runs.
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)

    existing: List[NewsItem] = []
    if out_path.exists():
        existing = _read_news_parquet(out_path)
        if overwrite:
            refreshed = {s.upper() for s in (symbols if symbols is not None else [i.symbol for i in items])}
            existing = [it for it in existing if it.symbol.upper() not in refreshed]

    # Merge + dedupe on (id, symbol) when ids exist, else (ts_ns, symbol, headline).
    merged: Dict[Any, NewsItem] = {}
    for it in existing + items:
        key = (it.id, it.symbol) if it.id else (it.ts_ns, it.symbol, it.headline)
        merged[key] = it
    rows = sorted(merged.values(), key=lambda x: (x.ts_ns, x.symbol))

    table = pa.table(
        {
            # Raw int64 ns keeps full precision; datetime objects are only microsecond-resolution.
            "ts_event": pa.array([r.ts_ns for r in rows], type=pa.int64()).cast(
                pa.timestamp("ns", tz="UTC")
            ),
            "symbol": pa.array([r.symbol for r in rows], type=pa.string()),
            "headline": pa.array([r.headline for r in rows], type=pa.string()),
            "body": pa.array([r.body for r in rows], type=pa.string()),
            "source": pa.array([r.source for r in rows], type=pa.string()),
            "url": pa.array([r.url for r in rows], type=pa.string()),
            "id": pa.array([r.id for r in rows], type=pa.string()),
        }
    )
    # Write via a temp file in the same directory: an interrupted run must not leave a truncated
    # parquet where the simulator expects a readable one.
    tmp = out_path.with_name(f".{out_path.name}.tmp-{os.getpid()}")
    try:
        pq.write_table(table, tmp)
        os.replace(tmp, out_path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
    return out_path


def _read_news_parquet(path: Path) -> List[NewsItem]:
    tab = pq.read_table(path)
    cols = {name: tab[name].to_pylist() for name in tab.schema.names if name != "ts_event"}
    # Read the timestamp as int64 rather than via to_pylist(): pyarrow hands back microsecond
    # datetime objects, which would silently round-trip away the nanoseconds on every merge.
    cols["ts_event"] = tab["ts_event"].cast(pa.int64()).to_pylist()
    n = tab.num_rows
    out: List[NewsItem] = []
    for i in range(n):
        ts = cols["ts_event"][i]
        ts_ns = _dt_to_ns(ts) if isinstance(ts, datetime) else int(ts)
        out.append(
            NewsItem(
                ts_ns=ts_ns,
                symbol=str(cols["symbol"][i]),
                headline=str(cols.get("headline", [""] * n)[i] or ""),
                body=str(cols.get("body", [""] * n)[i] or ""),
                source=str(cols.get("source", [""] * n)[i] or ""),
                url=str(cols.get("url", [""] * n)[i] or ""),
                id=str(cols.get("id", [""] * n)[i] or ""),
            )
        )
    return out


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Download breaking news for symbols on a day -> news.<DAY>.parquet (simulator-ready).",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--day", required=True, help="YYYY-MM-DD session date (interpreted in --tz).")
    p.add_argument("--symbols", required=True, nargs="+", help="One or more tickers (e.g. MNTS CYN).")
    p.add_argument("--provider", default="polygon", choices=["polygon", "benzinga", "sample"])
    p.add_argument("--out-dir", default=str(datapaths.DATABENTO_OUT))
    p.add_argument("--tz", default="America/New_York")
    # Window: by default capture the overnight catalyst through the trading day (extended hours).
    p.add_argument("--start-time", default="04:00:00", help="HH:MM:SS in --tz (start of news window).")
    p.add_argument("--end-time", default="20:00:00", help="HH:MM:SS in --tz (end of news window).")
    p.add_argument("--prev-day-hours", type=float, default=12.0,
                   help="Extend the window earlier by this many hours to catch overnight/after-hours catalysts.")
    p.add_argument("--api-key", default="", help="API key (env var / key file preferred).")
    p.add_argument("--overwrite", action="store_true",
                   help="Replace existing rows for --symbols instead of merging (other symbols in "
                        "the day file are kept).")
    args = p.parse_args(argv)

    end = _et_to_utc(args.day, args.end_time, args.tz)
    start = _et_to_utc(args.day, args.start_time, args.tz) - timedelta(hours=max(0.0, args.prev_day_hours))

    if args.provider == "sample":
        items = fetch_sample(symbols=args.symbols, start=start, end=end)
    elif args.provider == "polygon":
        key = resolve_api_key("polygon", args.api_key)
        items = fetch_polygon(api_key=key, symbols=args.symbols, start=start, end=end)
    else:
        key = resolve_api_key("benzinga", args.api_key)
        items = fetch_benzinga(api_key=key, symbols=args.symbols, start=start, end=end)

    out_path = Path(args.out_dir) / f"news.{args.day}.parquet"
    write_news_parquet(items, out_path, overwrite=args.overwrite, symbols=args.symbols)

    by_sym: Dict[str, int] = {}
    for it in items:
        by_sym[it.symbol] = by_sym.get(it.symbol, 0) + 1
    print(f"[news] provider={args.provider} window={start.isoformat()} -> {end.isoformat()}")
    print(f"[news] fetched {len(items)} items: " + (", ".join(f"{k}={v}" for k, v in sorted(by_sym.items())) or "none"))
    print(f"[news] wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
