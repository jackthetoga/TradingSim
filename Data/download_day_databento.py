# download_day_databento.py
# pip install databento pandas pyarrow

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files as market  # noqa: E402
import shutil
import tempfile
from typing import Sequence

import os
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import sys

# Keep the sibling import working whether this runs as a script or is imported from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from consolidate_mbp10 import consolidate as consolidate_mbp10  # noqa: E402


def _require_databento():
    """
    Import the databento SDK on demand.

    It used to be a module-level import, which meant the documented `--build-derived-only` path
    ("no API key required and no network calls") could not even start without the paid vendor SDK
    installed -- and neither could the bar-building functions, which is why they had no tests.
    """
    import databento as db  # noqa: PLC0415 - deliberately deferred; see docstring
    return db


@dataclass(frozen=True)
class SessionWindow:
    # Default to US equities regular session in Eastern Time.
    # (Extended hours vary by venue; if you want 04:00–20:00 ET, pass those explicitly.)
    start_time: str = "09:30:00"
    end_time: str = "16:00:00"
    tz: str = "America/New_York"

    def bounds(self, day: str) -> tuple[datetime, datetime]:
        """
        Returns timezone-aware datetimes (converted to UTC) for the requested session window.

        We avoid a hard pandas dependency so this file can run in minimal environments.
        """
        tz = ZoneInfo(self.tz)
        start_local = datetime.fromisoformat(f"{day}T{self.start_time}").replace(tzinfo=tz)
        end_local = datetime.fromisoformat(f"{day}T{self.end_time}").replace(tzinfo=tz)
        return start_local.astimezone(ZoneInfo("UTC")), end_local.astimezone(ZoneInfo("UTC"))


# Slack when comparing an existing file's coverage against a requested window. A session rarely
# has a print in its first or last few minutes (especially pre-market), so demanding exact bounds
# would warn on every complete file.
COVERAGE_TOLERANCE_NS = 15 * 60 * 1_000_000_000


def _ts_to_ns(dt: datetime) -> int:
    """Exact UTC epoch nanoseconds for an aware datetime (naive input is treated as UTC)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ZoneInfo("UTC"))
    delta = dt.astimezone(ZoneInfo("UTC")) - datetime(1970, 1, 1, tzinfo=ZoneInfo("UTC"))
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def _ensure_dir(p: Path) -> None:
    p.mkdir(parents=True, exist_ok=True)


def _write_parquet_atomic(table: pa.Table, out_path: Path) -> Path:
    """
    Write a parquet file atomically: build a sibling temp file, then rename over the target.

    Writing straight onto a live day file meant an interrupt, a network drop or a full disk left a
    truncated parquet where good (already-paid-for) data used to be. os.replace is atomic within a
    filesystem, so a reader either sees the old file or the complete new one.
    """
    out_path = Path(out_path)
    _ensure_dir(out_path.parent)
    tmp = out_path.with_name(out_path.name + ".tmp")
    try:
        pq.write_table(table, tmp)
        os.replace(tmp, out_path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
    return out_path


def _existing_symbols_in_parquet(parquet_path: Path) -> set[str]:
    """
    Return the set of unique values in the 'symbol' column for an existing parquet file.

    Uses streaming batch reads to avoid loading the entire dataset into memory.
    """
    if not parquet_path.exists():
        return set()

    pf = pq.ParquetFile(parquet_path)
    # Some older/malformed outputs might not have symbol mapping enabled.
    if "symbol" not in pf.schema.names:
        raise ValueError(
            f"{parquet_path} is missing a 'symbol' column. "
            "Re-download with map_symbols=True (or delete the file and re-run)."
        )

    out: set[str] = set()
    for batch in pf.iter_batches(columns=["symbol"], batch_size=250_000):
        col = batch.column(0)
        # Ensure Python strings (handles dictionary encoding, etc.)
        out.update(pa.compute.unique(col).to_pylist())

    # Drop nulls if present
    out.discard(None)  # type: ignore[arg-type]
    return out


def _symbol_time_coverage(parquet_path: Path) -> dict[str, tuple[int, int]]:
    """
    Return {symbol: (min_ts_ns, max_ts_ns)} for an existing parquet file.

    Symbol presence alone does not mean the file covers the window you are asking for: a first run
    with --start-time 09:30 and a second with 04:00 would otherwise skip the symbol as "already
    present" and leave a truncated session that replays as a silently incomplete day.
    """
    if not parquet_path.exists():
        return {}

    pf = pq.ParquetFile(parquet_path)
    if "symbol" not in pf.schema.names or "ts_event" not in pf.schema.names:
        return {}

    cov: dict[str, tuple[int, int]] = {}
    for batch in pf.iter_batches(columns=["symbol", "ts_event"], batch_size=250_000):
        tbl = pa.Table.from_batches([batch])
        ts = tbl.column("ts_event")
        if pa.types.is_timestamp(ts.type):
            ts = ts.cast(pa.int64())
        grouped = pa.Table.from_arrays(
            [tbl.column("symbol").cast(pa.string()), ts], names=["symbol", "ts"]
        ).group_by("symbol").aggregate([("ts", "min"), ("ts", "max")])

        syms = grouped.column("symbol").to_pylist()
        mins = grouped.column("ts_min").to_pylist()
        maxs = grouped.column("ts_max").to_pylist()
        for sym, lo, hi in zip(syms, mins, maxs):
            if sym is None or lo is None or hi is None:
                continue
            prev = cov.get(sym)
            cov[sym] = (min(prev[0], lo), max(prev[1], hi)) if prev else (int(lo), int(hi))
    return cov


def _sort_parquet_by_time(path: Path) -> bool:
    """
    Ensure a merged parquet is ascending by (symbol, timestamp). Returns True if it had to rewrite.

    Merging is a plain concatenation, so a file built incrementally holds one sorted run per
    download. Everything downstream -- the simulator bisects these arrays to place the replay
    cursor -- assumes a single ascending run, and silently returns nonsense windows when that does
    not hold. The check is cheap; the rewrite only happens when the file is actually out of order.
    """
    if not path.exists():
        return False
    pf = pq.ParquetFile(path)
    names = pf.schema_arrow.names
    ts_col = "ts_event" if "ts_event" in names else ("ts" if "ts" in names else None)
    if ts_col is None:
        return False

    keys = [("symbol", "ascending")] if "symbol" in names else []
    keys.append((ts_col, "ascending"))

    table = pq.read_table(path)
    ts = table.column(ts_col)
    if pa.types.is_timestamp(ts.type):
        ts = ts.cast(pa.int64())
    sym = table.column("symbol") if "symbol" in names else None

    # Only a within-symbol descent matters; symbols may legitimately be interleaved on disk.
    ts_list = ts.to_pylist()
    sym_list = sym.to_pylist() if sym is not None else [None] * len(ts_list)
    seen: dict = {}
    unsorted = False
    for s, t in zip(sym_list, ts_list):
        prev = seen.get(s)
        if prev is not None and t is not None and t < prev:
            unsorted = True
            break
        if t is not None:
            seen[s] = t
    if not unsorted:
        return False

    _write_parquet_atomic(table.sort_by(keys), path)
    print(f"  [fix] {path.name}: rows were out of time order; rewrote sorted by {keys}.")
    return True


def _merge_parquets_concat(
    parquet_paths: Sequence[Path],
    out_path: Path,
    *,
    batch_size: int = 250_000,
) -> Path:
    """
    Concatenate multiple parquet files into one parquet file, streaming batches.

    Notes:
    - This performs a local rewrite of the output file (Parquet isn't safely "appendable" in-place),
      but it avoids *re-downloading* existing symbols from Databento.
    - Assumes schemas are compatible. If not, we raise with a clear error.
    """
    parquet_paths = [p for p in parquet_paths if p.exists()]
    if not parquet_paths:
        raise FileNotFoundError("No parquet inputs provided to merge.")

    first_pf = pq.ParquetFile(parquet_paths[0])
    schema = first_pf.schema_arrow

    # Validate compatibility up-front to fail fast. The base file's columns win: inputs
    # carrying extra columns (e.g. raw rtype/publisher_id/instrument_id from a fresh API
    # download merged into a normalized file) are projected down to the base schema.
    for p in parquet_paths[1:]:
        pf = pq.ParquetFile(p)
        other_names = pf.schema_arrow.names
        if other_names != schema.names:
            missing = [c for c in schema.names if c not in other_names]
            if missing:
                raise ValueError(
                    "Parquet schema column mismatch while merging:\n"
                    f"- base: {parquet_paths[0].name}: {schema.names}\n"
                    f"- other: {p.name}: {other_names}\n"
                    f"- other is missing base columns {missing}. "
                    "Consider re-downloading into a fresh file."
                )
            extra = [c for c in other_names if c not in schema.names]
            if extra:
                print(f"  [merge] {p.name}: dropping extra columns {extra} to match {parquet_paths[0].name}")

    tmp_out = out_path.with_suffix(out_path.suffix + ".tmp")
    if tmp_out.exists():
        tmp_out.unlink()

    with pq.ParquetWriter(tmp_out, schema=schema) as writer:
        for p in parquet_paths:
            pf = pq.ParquetFile(p)
            # Best-effort type check (names checked above). If types differ, we try to cast.
            for batch in pf.iter_batches(batch_size=batch_size):
                tbl = pa.Table.from_batches([batch])
                if tbl.schema != schema:
                    tbl = tbl.select(schema.names).cast(schema, safe=False)
                writer.write_table(tbl)

    tmp_out.replace(out_path)
    _sort_parquet_by_time(out_path)
    return out_path


def _merge_parquets_concat_columns(
    parquet_paths: Sequence[Path],
    out_path: Path,
    *,
    columns: Sequence[str],
    batch_size: int = 250_000,
) -> Path:
    """
    Concatenate multiple parquet files into one parquet file, streaming batches, keeping only `columns`.

    This is safer than `_merge_parquets_concat` when inputs may come from different datasets that
    include extra columns or differ slightly in schema details. The simulator only needs a subset
    of MBP-10 columns; we write a stable merged schema for those columns.
    """
    parquet_paths = [p for p in parquet_paths if p.exists()]
    if not parquet_paths:
        raise FileNotFoundError("No parquet inputs provided to merge.")

    first_pf = pq.ParquetFile(parquet_paths[0])
    schema0 = first_pf.schema_arrow
    missing0 = [c for c in columns if c not in schema0.names]
    if missing0:
        raise ValueError(
            f"Base parquet {parquet_paths[0].name} is missing required columns {missing0}. "
            f"Columns present: {schema0.names}"
        )
    out_schema = pa.schema([schema0.field(c) for c in columns])

    tmp_out = out_path.with_suffix(out_path.suffix + ".tmp")
    if tmp_out.exists():
        tmp_out.unlink()

    with pq.ParquetWriter(tmp_out, schema=out_schema) as writer:
        for p in parquet_paths:
            pf = pq.ParquetFile(p)
            missing = [c for c in columns if c not in pf.schema_arrow.names]
            if missing:
                raise ValueError(
                    f"Parquet {p.name} is missing required columns {missing}. "
                    f"Columns present: {pf.schema_arrow.names}"
                )
            for batch in pf.iter_batches(columns=list(columns), batch_size=batch_size):
                tbl = pa.Table.from_batches([batch])
                if tbl.schema != out_schema:
                    tbl = tbl.cast(out_schema, safe=False)
                writer.write_table(tbl)

    tmp_out.replace(out_path)
    _sort_parquet_by_time(out_path)
    return out_path


def fetch_to_parquet_incremental(
    client: db.Historical,
    *,
    dataset: str,
    schema: str,
    symbols: Sequence[str],
    start: datetime,
    end: datetime,
    out_path: Path,
    overwrite: bool = False,
) -> Path:
    """
    Ensure `out_path` contains data for `symbols` over [start, end].

    If `out_path` exists and overwrite=False, we only download symbols that are missing from the file,
    then merge locally.
    """
    desired = list(dict.fromkeys(symbols))  # stable unique
    if overwrite or not out_path.exists():
        fetch_to_parquet(
            client,
            dataset=dataset,
            schema=schema,
            symbols=desired,
            start=start,
            end=end,
            out_path=out_path,
        )
        # Databento delivers in receive order; on consolidated feeds ts_event can step back a few ms.
        _sort_parquet_by_time(out_path)
        return out_path

    existing = _existing_symbols_in_parquet(out_path)
    missing = [s for s in desired if s not in existing]

    # A symbol already in the file may still be short of the requested window.
    coverage = _symbol_time_coverage(out_path)
    want_lo, want_hi = _ts_to_ns(start), _ts_to_ns(end)
    short = [
        s for s in desired
        if s in existing and s in coverage
        and (coverage[s][0] > want_lo + COVERAGE_TOLERANCE_NS
             or coverage[s][1] < want_hi - COVERAGE_TOLERANCE_NS)
    ]
    if short:
        print(
            f"WARNING ({dataset}/{schema}) in {out_path.name}: {short} present but covering a "
            f"narrower window than requested "
            f"[{start.isoformat()} .. {end.isoformat()}]. Re-run with --overwrite to refetch the "
            f"full window; keeping existing rows for now."
        )

    if not missing:
        print(f"Already present ({dataset}/{schema}) in {out_path.name}: {sorted(existing)}")
        return out_path

    print(f"Incremental download ({dataset}/{schema}): missing symbols {missing} -> {out_path.name}")

    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        tmp_new = td_path / f"{out_path.stem}.new{out_path.suffix}"
        fetch_to_parquet(
            client,
            dataset=dataset,
            schema=schema,
            symbols=missing,
            start=start,
            end=end,
            out_path=tmp_new,
        )
        # Merge existing + new into the original out_path.
        _merge_parquets_concat([out_path, tmp_new], out_path)

    return out_path


def fetch_to_parquet(
    client: db.Historical,
    *,
    dataset: str,
    schema: str,
    symbols: Sequence[str],
    start: datetime,
    end: datetime,
    out_path: Path,
) -> Path:
    """
    Streams Databento data directly to Parquet without building a giant in-memory DataFrame.
    """
    store = client.timeseries.get_range(
        dataset=dataset,
        schema=schema,
        stype_in="raw_symbol",
        symbols=list(symbols),
        start=start,
        end=end,
    )

    # Parquet transcoding supports symbol mapping (instrument_id -> symbol) and price conversion.
    store.to_parquet(
        out_path.as_posix(),
        map_symbols=True,
        # Keep timestamps as proper tz-aware UTC datetimes when possible.
        pretty_ts=True,
        # Use float prices (recommended for analysis/backtests). "fixed" stores 1e-9 units as ints.
        price_type="float",
    )
    return out_path


def _parquet_has_rows(parquet_path: Path) -> bool:
    if not parquet_path.exists():
        return False
    pf = pq.ParquetFile(parquet_path)
    md = pf.metadata
    if md is None:
        return False
    return md.num_rows > 0


def fetch_trades_with_dataset_fallback(
    client: db.Historical,
    *,
    symbols: Sequence[str],
    start: datetime,
    end: datetime,
    out_path: Path,
    overwrite: bool = False,
    dataset_priority: Sequence[str] = ("XNAS.BASIC", "XNYS.PILLAR", "EDGX.PITCH", "EDGA.PITCH", "EQUS.MINI"),
) -> Path:
    """
    Trades-only downloader: try multiple datasets in priority order, but always write to `out_path`.

    This is used by `download_day_databento_not_EQUS.py` to prefer venue-specific feeds for trades
    when available, falling back to EQUS.MINI as a last resort.
    """
    desired = list(dict.fromkeys(symbols))  # stable unique
    if not desired:
        raise ValueError("No symbols provided.")

    if overwrite or not out_path.exists():
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            tmp = td_path / f"{out_path.stem}.candidate{out_path.suffix}"
            errors: list[tuple[str, str]] = []
            for dataset in dataset_priority:
                try:
                    if tmp.exists():
                        tmp.unlink()
                    fetch_to_parquet(
                        client,
                        dataset=dataset,
                        schema="trades",
                        symbols=desired,
                        start=start,
                        end=end,
                        out_path=tmp,
                    )
                    if _parquet_has_rows(tmp):
                        tmp.replace(out_path)
                        print(f"Trades dataset selected: {dataset} -> {out_path.name}")
                        return out_path
                    errors.append((dataset, "download succeeded but returned 0 rows"))
                except Exception as e:  # noqa: BLE001 - best-effort fallback across datasets
                    errors.append((dataset, f"{type(e).__name__}: {e}"))

        raise RuntimeError(
            "Failed to download trades from any dataset. Attempts:\n"
            + "\n".join([f"- {ds}: {msg}" for ds, msg in errors])
        )

    # Incremental path: keep existing out_path, only fetch missing symbols, then merge.
    existing = _existing_symbols_in_parquet(out_path)
    missing = [s for s in desired if s not in existing]
    if not missing:
        print(f"Already present (trades) in {out_path.name}: {sorted(existing)}")
        return out_path

    print(f"Incremental download (trades): missing symbols {missing} -> {out_path.name}")
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        tmp_new = td_path / f"{out_path.stem}.new{out_path.suffix}"
        errors: list[tuple[str, str]] = []
        for dataset in dataset_priority:
            try:
                if tmp_new.exists():
                    tmp_new.unlink()
                fetch_to_parquet(
                    client,
                    dataset=dataset,
                    schema="trades",
                    symbols=missing,
                    start=start,
                    end=end,
                    out_path=tmp_new,
                )
                if _parquet_has_rows(tmp_new):
                    _merge_parquets_concat([out_path, tmp_new], out_path)
                    print(f"Trades dataset selected (incremental): {dataset} -> {out_path.name}")
                    return out_path
                errors.append((dataset, "download succeeded but returned 0 rows"))
            except Exception as e:  # noqa: BLE001 - best-effort fallback across datasets
                errors.append((dataset, f"{type(e).__name__}: {e}"))

    raise RuntimeError(
        "Failed to incrementally download trades from any dataset. Attempts:\n"
        + "\n".join([f"- {ds}: {msg}" for ds, msg in errors])
    )


def fetch_with_dataset_fallback(
    client: db.Historical,
    *,
    schema: str,
    symbols: Sequence[str],
    start: datetime,
    end: datetime,
    out_path: Path,
    overwrite: bool = False,
    dataset_priority: Sequence[str],
) -> Path:
    """
    Generic downloader: try multiple datasets in priority order for the same schema, but always
    write to `out_path` (so naming conventions stay stable even when the selected dataset changes).
    """
    desired = list(dict.fromkeys(symbols))  # stable unique
    if not desired:
        raise ValueError("No symbols provided.")

    if overwrite or not out_path.exists():
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            tmp = td_path / f"{out_path.stem}.candidate{out_path.suffix}"
            errors: list[tuple[str, str]] = []
            for dataset in dataset_priority:
                try:
                    if tmp.exists():
                        tmp.unlink()
                    fetch_to_parquet(
                        client,
                        dataset=dataset,
                        schema=schema,
                        symbols=desired,
                        start=start,
                        end=end,
                        out_path=tmp,
                    )
                    if _parquet_has_rows(tmp):
                        tmp.replace(out_path)
                        print(f"{schema} dataset selected: {dataset} -> {out_path.name}")
                        return out_path
                    errors.append((dataset, "download succeeded but returned 0 rows"))
                except Exception as e:  # noqa: BLE001 - best-effort fallback across datasets
                    errors.append((dataset, f"{type(e).__name__}: {e}"))

        raise RuntimeError(
            f"Failed to download {schema} from any dataset. Attempts:\n"
            + "\n".join([f"- {ds}: {msg}" for ds, msg in errors])
        )

    # Incremental path: keep existing out_path, only fetch missing symbols, then merge.
    existing = _existing_symbols_in_parquet(out_path)
    missing = [s for s in desired if s not in existing]
    if not missing:
        print(f"Already present ({schema}) in {out_path.name}: {sorted(existing)}")
        return out_path

    print(f"Incremental download ({schema}): missing symbols {missing} -> {out_path.name}")
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        tmp_new = td_path / f"{out_path.stem}.new{out_path.suffix}"
        errors: list[tuple[str, str]] = []
        for dataset in dataset_priority:
            try:
                if tmp_new.exists():
                    tmp_new.unlink()
                fetch_to_parquet(
                    client,
                    dataset=dataset,
                    schema=schema,
                    symbols=missing,
                    start=start,
                    end=end,
                    out_path=tmp_new,
                )
                if _parquet_has_rows(tmp_new):
                    _merge_parquets_concat([out_path, tmp_new], out_path)
                    print(f"{schema} dataset selected (incremental): {dataset} -> {out_path.name}")
                    return out_path
                errors.append((dataset, "download succeeded but returned 0 rows"))
            except Exception as e:  # noqa: BLE001 - best-effort fallback across datasets
                errors.append((dataset, f"{type(e).__name__}: {e}"))

    raise RuntimeError(
        f"Failed to incrementally download {schema} from any dataset. Attempts:\n"
        + "\n".join([f"- {ds}: {msg}" for ds, msg in errors])
    )


DEPTH_DATASETS = ("XNAS.ITCH", "EDGX.PITCH", "BATS.PITCH")


def fetch_mbp10_multi_venue_combined(
    client: db.Historical,
    *,
    symbols: Sequence[str],
    start: datetime,
    end: datetime,
    out_dir: Path,
    day: str,
    overwrite: bool = False,
    datasets: Sequence[str] = DEPTH_DATASETS,
) -> Path:
    """
    Download MBP-10 from multiple venues and consolidate into a single simulator-compatible file.

    The final filename identifies the requested venue set. Per-venue files stay temporary.

    This used to row-concatenate the venue files, which produced venue 1's entire session followed
    by venue 2's and then venue 3's. That is not a consolidated book and it is not time-ordered, so
    the Simulator's `_bisect_right(day.mbp_ts, ...)` returned meaningless positions and replay broke
    at every venue boundary. `consolidate_mbp10` instead replays all venues in timestamp order and
    sums resting size at equal prices -- see Data/consolidate_mbp10.py.
    """
    out_dir = Path(out_dir)
    _ensure_dir(out_dir)

    if sorted(datasets) == sorted(DEPTH_DATASETS):
        source = market.DEPTH
    elif tuple(datasets) == ("XNAS.ITCH",):
        source = "DATABENTO.XNAS_ITCH"
    else:
        raise ValueError(f"No market file source for depth venues: {datasets}")
    combined = market.resolve(out_dir, day, market.BOOK, source=source)

    # Simulator only reads these columns for MBP-10:
    mbp_cols = (
        ["ts_event", "symbol"]
        + [f"bid_px_{i:02d}" for i in range(10)]
        + [f"bid_sz_{i:02d}" for i in range(10)]
        + [f"ask_px_{i:02d}" for i in range(10)]
        + [f"ask_sz_{i:02d}" for i in range(10)]
    )

    desired = list(dict.fromkeys(symbols))  # stable unique
    if not desired:
        raise ValueError("No symbols provided.")

    # Fresh build: download all requested symbols from each venue, then merge into the combined file.
    if overwrite or not combined.exists():
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            per_venue_tmp: list[Path] = []
            for ds in datasets:
                p = td_path / f"{ds}.{day}.mbp-10.parquet"
                fetch_to_parquet(
                    client,
                    dataset=ds,
                    schema="mbp-10",
                    symbols=desired,
                    start=start,
                    end=end,
                    out_path=p,
                )
                per_venue_tmp.append(p)
            consolidate_mbp10(per_venue_tmp, combined)
        return combined

    # Incremental build: only download missing symbols, merge them, then merge with the existing combined file.
    existing = _existing_symbols_in_parquet(combined)
    missing = [s for s in desired if s not in existing]
    if not missing:
        print(f"Already present (mbp-10 combined) in {combined.name}: {sorted(existing)}")
        return combined

    print(f"Incremental download (mbp-10 combined): missing symbols {missing} -> {combined.name}")
    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        per_venue_tmp: list[Path] = []
        for ds in datasets:
            p = td_path / f"{ds}.{day}.mbp-10.parquet"
            fetch_to_parquet(
                client,
                dataset=ds,
                schema="mbp-10",
                symbols=missing,
                start=start,
                end=end,
                out_path=p,
            )
            per_venue_tmp.append(p)

        merged_missing = td_path / "missing.parquet"
        consolidate_mbp10(per_venue_tmp, merged_missing)
        # Row concatenation is safe here only because the two files hold disjoint symbols: each
        # symbol's rows stay contiguous and internally sorted, which is all the Simulator needs
        # since it reads one symbol at a time via predicate pushdown (order-preserving).
        _merge_parquets_concat_columns([combined, merged_missing], combined, columns=mbp_cols)

    return combined


def build_ohlcv_1s_from_trades(
    trades_parquet: Path,
    out_path: Path,
    *,
    symbols: Sequence[str] | None = None,
) -> Path:
    """
    Build `ohlcv-1s` from the trade tape, for days where the OHLCV schema was never downloaded.

    The Simulator's data catalog refuses to list a day that has no OHLCV parquet, even when depth
    and tape are both present, so such a day cannot be opened at all -- while rcbot replays it
    happily from mbp-10 plus trades alone. Aggregating the tape locally closes that gap without
    spending another Databento request.

    The result is not byte-identical to a vendor `ohlcv-1s`: it carries only the seven columns the
    Simulator and the derived-bar builder read, and its volume counts the prints in this file, so a
    tape restricted to a session window yields bars restricted the same way. Prefer the vendor
    schema when it is available.
    """
    cols = ["symbol", "ts_event", "price", "size"]
    schema_names = set(pq.ParquetFile(trades_parquet).schema.names)
    for extra in ("action", "sequence"):
        if extra in schema_names:
            cols.append(extra)
    table = pq.read_table(trades_parquet, columns=cols)

    for required in ("symbol", "ts_event", "price", "size"):
        if required not in table.column_names:
            raise ValueError(
                f"Expected a {required!r} column in {trades_parquet.name}. "
                f"Columns: {table.column_names}"
            )

    # The IBKR recorder writes ts_event as int64 epoch ns while Databento writes a timestamp, and
    # both formats live in the same directory. Normalising here is what DataCatalog._ts_array_to_ns
    # and rcbot's replay reader already do.
    ts = table["ts_event"]
    ts_idx = table.schema.get_field_index("ts_event")
    if pa.types.is_integer(ts.type):
        table = table.set_column(
            ts_idx, "ts_event", pc.cast(pc.cast(ts, pa.int64()), pa.timestamp("ns", tz="UTC"))
        )
    elif pa.types.is_timestamp(ts.type):
        if ts.type.tz is None:
            table = table.set_column(ts_idx, "ts_event", pc.assume_timezone(ts, "UTC"))
        elif ts.type.tz != "UTC":
            table = table.set_column(
                ts_idx, "ts_event", pc.cast(ts, pa.timestamp("ns", tz="UTC"))
            )
    else:
        raise ValueError(f"Expected ts_event to be a timestamp or epoch-ns integer, got {ts.type}")

    # 'T' is an executed print; anything else on the tape (cancels, corrections) is not volume.
    if "action" in table.column_names:
        table = table.filter(pc.equal(table["action"], "T"))

    if symbols is not None:
        sym_set = set(symbols)
        mask = pa.array([s in sym_set for s in table["symbol"].to_pylist()])
        table = table.filter(mask)

    # Ties on ts_event are common -- a sweep prints several venues at the same nanosecond -- so the
    # open and close of a second are only well defined once the rows are ordered by sequence too.
    sort_keys = [("symbol", "ascending"), ("ts_event", "ascending")]
    if "sequence" in table.column_names:
        sort_keys.append(("sequence", "ascending"))
    table = pc.take(table, pc.sort_indices(table, sort_keys=sort_keys))

    ts_ns = pc.cast(table["ts_event"], pa.int64())
    one_sec = pa.scalar(1_000_000_000, pa.int64())
    # pyarrow.compute has no floor_divide in some builds; timestamps here are non-negative, so
    # integer division is floor division. Same reasoning as build_bars_from_ohlcv_1s.
    table = table.append_column("_row", pa.array(range(table.num_rows), type=pa.int64()))
    table = table.append_column(
        "_second_ns", pc.multiply(pc.divide(ts_ns, one_sec), one_sec)
    )

    agg = (
        table.group_by(["symbol", "_second_ns"])
        .aggregate([("price", "max"), ("price", "min"), ("size", "sum"), ("_row", "min"), ("_row", "max")])
        .rename_columns(["symbol", "_second_ns", "high", "low", "volume", "_row_min", "_row_max"])
    )

    # Positional lookup rather than a join: pyarrow's hash join does not preserve row order above
    # roughly 32k rows, which once silently paired every bar's open with another symbol's close.
    # `_row` is an index into the sorted table, so taking by it is exact by construction.
    price_col = table["price"]
    opens = pc.take(price_col, agg["_row_min"])
    closes = pc.take(price_col, agg["_row_max"])

    out = pa.table(
        {
            "symbol": agg["symbol"],
            "ts_event": pc.cast(agg["_second_ns"], pa.timestamp("ns", tz="UTC")),
            "open": pc.cast(opens, pa.float64()),
            "high": pc.cast(agg["high"], pa.float64()),
            "low": pc.cast(agg["low"], pa.float64()),
            "close": pc.cast(closes, pa.float64()),
            "volume": pc.cast(agg["volume"], pa.uint64()),
        }
    )
    # The Simulator binary-searches the timestamp column, so it must arrive sorted.
    out = pc.take(out, pc.sort_indices(out, sort_keys=[("symbol", "ascending"), ("ts_event", "ascending")]))

    _write_parquet_atomic(out, out_path)
    return out_path


def build_bars_from_ohlcv_1s(
    ohlcv_1s_parquet: Path,
    out_path: Path,
    *,
    freq: str,
    tz: str = "America/New_York",
    symbols: Sequence[str] | None = None,
) -> Path:
    """
    Build higher-timeframe OHLCV bars from Databento ohlcv-1s.

    This implementation intentionally avoids pandas, since some environments (e.g. NumPy 2.x
    with an older binary pandas) may not be able to import it.

    Rules per bucket (size N seconds):
    - open  = open of the earliest 1s row present in the bucket
    - high  = max(high)
    - low   = min(low)
    - close = close of the latest 1s row present in the bucket
    - volume = sum(volume)

    Notes:
    - Databento `ohlcv-1s` can be sparse (not every second trades). We therefore **do not**
      require a "full" bucket to emit a bar; any bucket with at least one 1s row is kept.
    - Output parquet has columns: symbol, ts, open, high, low, close, volume
    """
    freq_map = {"10s": 10, "1min": 60, "5min": 300}
    if freq not in freq_map:
        raise ValueError(f"Unsupported freq={freq!r}. Supported: {sorted(freq_map)}")
    bucket_sec = freq_map[freq]
    bucket_ns = bucket_sec * 1_000_000_000
    end_offset_ns = (bucket_sec - 1) * 1_000_000_000

    cols = ["symbol", "ts_event", "open", "high", "low", "close", "volume"]
    table = pq.read_table(ohlcv_1s_parquet, columns=cols)

    # Normalize timestamp column name to ts_event, and ensure tz=UTC.
    if "ts_event" not in table.column_names:
        raise ValueError(f"Expected 'ts_event' column in {ohlcv_1s_parquet.name}. Columns: {table.column_names}")
    ts = table["ts_event"]
    if not pa.types.is_timestamp(ts.type):
        raise ValueError(f"Expected ts_event to be timestamp, got {ts.type}")
    if ts.type.tz != "UTC":
        ts = pc.assume_timezone(ts, "UTC")
        table = table.set_column(table.schema.get_field_index("ts_event"), "ts_event", ts)

    if "symbol" not in table.column_names:
        raise ValueError(f"Expected a 'symbol' column (map_symbols=True). Columns: {table.column_names}")

    # Optional symbol filter
    if symbols is not None:
        sym_set = set(symbols)
        sym_arr = table["symbol"]
        mask = pa.array([s in sym_set for s in sym_arr.to_pylist()])
        table = table.filter(mask)

    # Sort by symbol, ts_event so "first/last" within bucket is deterministic.
    sort_idx = pc.sort_indices(table, sort_keys=[("symbol", "ascending"), ("ts_event", "ascending")])
    table = pc.take(table, sort_idx)

    # Create bucket start as epoch ns integer
    ts_ns = pc.cast(table["ts_event"], pa.int64())
    table = table.append_column("_ts_ns", ts_ns)
    # NOTE: pyarrow.compute does not expose floor_divide in some versions (e.g. pyarrow 21).
    # For non-negative int64 timestamps, integer division is equivalent to floor division.
    bucket_ns_s = pa.scalar(bucket_ns, pa.int64())
    bucket_start_ns = pc.multiply(pc.divide(ts_ns, bucket_ns_s), bucket_ns_s)
    table = table.append_column("_bucket_start_ns", bucket_start_ns)

    # Aggregate high/low/volume + min/max ts per (symbol, bucket).
    # We avoid ordered aggregations ("first"/"last") since they can be unsupported in some builds.
    gb = table.group_by(["symbol", "_bucket_start_ns"])
    agg = gb.aggregate(
        [
            ("high", "max"),
            ("low", "min"),
            ("volume", "sum"),
            ("_ts_ns", "min"),
            ("_ts_ns", "max"),
        ]
    ).rename_columns(["symbol", "_bucket_start_ns", "high", "low", "volume", "_ts_min", "_ts_max"])

    # Resolve each bucket's open/close from the earliest/latest 1s row in that bucket.
    #
    # This used to build two independent `Table.join()` results and read `open` from one, `close`
    # from the other and `high`/`low` from `agg`, assuming all three came back in the same row order.
    # pyarrow's hash join gives no such guarantee: above roughly 32k left-hand rows Acero
    # parallelizes and the output order changes, so every bar silently took its open and close from
    # a DIFFERENT symbol. That produced candles whose open/close sat far outside their own high/low,
    # with nothing raised. Existing files were small enough to escape it, but ~26 symbols in one day
    # is enough to cross the threshold.
    #
    # Instead, index the sorted source rows directly. `table` is already sorted by
    # (symbol, ts_event), and _ts_min/_ts_max are real values from it, so a positional lookup keyed
    # on (symbol, _ts_ns) is exact and order-preserving by construction.
    sym_col = table["symbol"].to_pylist()
    ts_col = table["_ts_ns"].to_pylist()
    open_col = table["open"].to_pylist()
    close_col = table["close"].to_pylist()

    # First and last occurrence of each (symbol, ts_ns). Duplicate 1s rows for the same key can
    # occur when day files have been merged, so keep first-open / last-close semantics.
    first_idx: dict[tuple[object, int], int] = {}
    last_idx: dict[tuple[object, int], int] = {}
    for i, (s, t) in enumerate(zip(sym_col, ts_col)):
        key = (s, t)
        if key not in first_idx:
            first_idx[key] = i
        last_idx[key] = i

    agg_sym = agg["symbol"].to_pylist()
    agg_tmin = agg["_ts_min"].to_pylist()
    agg_tmax = agg["_ts_max"].to_pylist()

    opens: list[object] = []
    closes: list[object] = []
    keep_mask: list[bool] = []
    for s, tmin, tmax in zip(agg_sym, agg_tmin, agg_tmax):
        oi = first_idx.get((s, tmin))
        ci = last_idx.get((s, tmax))
        if oi is None or ci is None or open_col[oi] is None or close_col[ci] is None:
            opens.append(None)
            closes.append(None)
            keep_mask.append(False)
            continue
        opens.append(open_col[oi])
        closes.append(close_col[ci])
        keep_mask.append(True)

    out = pa.table(
        {
            "symbol": agg["symbol"],
            # output ts is bucket start as timestamp[ns, tz=UTC]
            "ts": pc.cast(agg["_bucket_start_ns"], pa.timestamp("ns", tz="UTC")),
            "open": pa.array(opens, type=table.schema.field("open").type),
            "high": agg["high"],
            "low": agg["low"],
            "close": pa.array(closes, type=table.schema.field("close").type),
            "volume": agg["volume"],
        }
    )
    if not all(keep_mask):
        out = out.filter(pa.array(keep_mask))

    # group_by().aggregate() makes no promise about output order, and Acero parallelizes above a
    # few tens of thousands of rows, so bars come back shuffled once a day is busy enough. The
    # Simulator binary-searches this column and repairs disorder at load time with a warning; sort
    # here so it never has to. Small inputs happened to come out ordered, which hid this.
    out = pc.take(
        out, pc.sort_indices(out, sort_keys=[("symbol", "ascending"), ("ts", "ascending")])
    )

    _write_parquet_atomic(out, out_path)
    return out_path


def build_10s_bars_from_ohlcv_1s(
    ohlcv_1s_parquet: Path,
    out_path: Path,
    tz: str = "America/New_York",
    symbols: Sequence[str] | None = None,
) -> Path:
    return build_bars_from_ohlcv_1s(ohlcv_1s_parquet, out_path, freq="10s", tz=tz, symbols=symbols)


def build_1m_bars_from_ohlcv_1s(
    ohlcv_1s_parquet: Path,
    out_path: Path,
    tz: str = "America/New_York",
    symbols: Sequence[str] | None = None,
) -> Path:
    return build_bars_from_ohlcv_1s(ohlcv_1s_parquet, out_path, freq="1min", tz=tz, symbols=symbols)


def build_5m_bars_from_ohlcv_1s(
    ohlcv_1s_parquet: Path,
    out_path: Path,
    tz: str = "America/New_York",
    symbols: Sequence[str] | None = None,
) -> Path:
    return build_bars_from_ohlcv_1s(ohlcv_1s_parquet, out_path, freq="5min", tz=tz, symbols=symbols)


# Databento history starts here for every dataset this downloader uses.
DATABENTO_HISTORY_START = "2018-05-01"
# XNAS.BASIC (Nasdaq Basic: Nasdaq plus the FINRA/Nasdaq TRF, close to a consolidated tape) starts
# here. Earlier days fall back to XNAS.ITCH trades: Nasdaq's own prints only, so volume is a
# fraction of the consolidated tape and off-exchange prints are missing.
XNAS_BASIC_START = "2024-07-01"


def trades_dataset_for(day: str) -> str:
    if day < DATABENTO_HISTORY_START:
        raise ValueError(f"{day}: Databento has no equities history before {DATABENTO_HISTORY_START}")
    return "XNAS.BASIC" if day >= XNAS_BASIC_START else "XNAS.ITCH"


def rollup_paths(ohlcv_1s: Path) -> tuple[Path, Path, Path]:
    """Carry forward a known 1s source. Old prefixes do not establish a publisher."""
    source, day, _ = market.parse(ohlcv_1s)
    return tuple(
        market.resolve(ohlcv_1s.parent, day, kind, source=source or "DERIVED.BARS")
        for kind in market.BARS[1:]
    )


def download_day(
    *,
    day: str,                  # "YYYY-MM-DD" (treated as US/Eastern session date)
    symbols: Sequence[str],
    out_dir: str = str(datapaths.DATABENTO_OUT),
    window: SessionWindow = SessionWindow(),
    download_trades: bool = True,
    download_ohlcv1s: bool = True,
    download_mbp10: bool = True,
    overwrite: bool = False,
) -> None:
    out = Path(out_dir)
    _ensure_dir(out)

    start, end = window.bounds(day)

    # Check every requested destination before spending credits or changing any files.
    if download_trades:
        dataset = trades_dataset_for(day)
        trades_path = market.resolve(out, day, market.TAPE, source="DATABENTO." + dataset.replace(".", "_"))
    if download_ohlcv1s:
        ohlcv1s_path = market.resolve(out, day, "ohlcv-1s", source="DATABENTO.BATS_PITCH")
        bars10s_path, bars1m_path, bars5m_path = rollup_paths(ohlcv1s_path)
    if download_mbp10:
        market.resolve(out, day, market.BOOK, source=market.DEPTH)

    client = _require_databento().Historical()  # uses DATABENTO_API_KEY env var
    if download_trades:
        fetch_to_parquet_incremental(
            client,
            dataset=dataset,
            schema="trades",
            symbols=symbols,
            start=start,
            end=end,
            out_path=trades_path,
            overwrite=overwrite,
        )
    if download_ohlcv1s:
        # Per user requirement: 1s OHLCV from BATS.PITCH only (no fallback).
        fetch_to_parquet_incremental(
            client,
            dataset="BATS.PITCH",
            schema="ohlcv-1s",
            symbols=symbols,
            start=start,
            end=end,
            out_path=ohlcv1s_path,
            overwrite=overwrite,
        )
        # Build derived bars (local resampling, no extra API usage).
        # We only build bars for symbols that are missing in each derived file, then merge locally.
        existing_10s = _existing_symbols_in_parquet(bars10s_path) if bars10s_path.exists() else set()
        missing_10s = [s for s in symbols if s not in existing_10s] if not overwrite else list(symbols)
        existing_1m = _existing_symbols_in_parquet(bars1m_path) if bars1m_path.exists() else set()
        missing_1m = [s for s in symbols if s not in existing_1m] if not overwrite else list(symbols)
        existing_5m = _existing_symbols_in_parquet(bars5m_path) if bars5m_path.exists() else set()
        missing_5m = [s for s in symbols if s not in existing_5m] if not overwrite else list(symbols)

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            if overwrite or not bars10s_path.exists():
                build_10s_bars_from_ohlcv_1s(ohlcv1s_path, bars10s_path, tz=window.tz, symbols=symbols)
            elif missing_10s:
                tmp = td_path / f"{bars10s_path.stem}.new{bars10s_path.suffix}"
                build_10s_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_10s)
                _merge_parquets_concat([bars10s_path, tmp], bars10s_path)

            if overwrite or not bars1m_path.exists():
                build_1m_bars_from_ohlcv_1s(ohlcv1s_path, bars1m_path, tz=window.tz, symbols=symbols)
            elif missing_1m:
                tmp = td_path / f"{bars1m_path.stem}.new{bars1m_path.suffix}"
                build_1m_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_1m)
                _merge_parquets_concat([bars1m_path, tmp], bars1m_path)

            if overwrite or not bars5m_path.exists():
                build_5m_bars_from_ohlcv_1s(ohlcv1s_path, bars5m_path, tz=window.tz, symbols=symbols)
            elif missing_5m:
                tmp = td_path / f"{bars5m_path.stem}.new{bars5m_path.suffix}"
                build_5m_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_5m)
                _merge_parquets_concat([bars5m_path, tmp], bars5m_path)
    if download_mbp10:
        mbp10_path = fetch_mbp10_multi_venue_combined(
            client,
            symbols=symbols,
            start=start,
            end=end,
            out_dir=out,
            day=day,
            overwrite=overwrite,
            datasets=DEPTH_DATASETS,
        )

    print("Wrote:")
    if download_trades:
        print(" ", trades_path)
    if download_ohlcv1s:
        print(" ", ohlcv1s_path)
        print(" ", bars10s_path)
        print(" ", bars1m_path)
        print(" ", bars5m_path)
    if download_mbp10:
        print(" ", mbp10_path)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Download a window of Databento data to Parquet (safe for small tests).")
    p.add_argument("--day", required=True, help="YYYY-MM-DD (session date, interpreted in America/New_York by default)")
    p.add_argument("--symbols", required=True, nargs="+", help="One or more raw symbols (e.g. MNTS)")
    p.add_argument("--out-dir", default=str(datapaths.DATABENTO_OUT))
    p.add_argument("--tz", default="America/New_York")
    p.add_argument("--start-time", default="09:30:00", help="HH:MM:SS in --tz (e.g. 09:30:00)")
    p.add_argument("--end-time", default="09:33:00", help="HH:MM:SS in --tz (e.g. 09:33:00 for a 3-min test)")
    p.add_argument(
        "--overwrite",
        action="store_true",
        help="Force a full re-download (and rebuild derived bars) for the provided symbols, even if present in existing parquet files.",
    )
    p.add_argument(
        "--build-derived-only",
        action="store_true",
        help="Do NOT download anything. Only build 10s/1m/5m bars from an existing ohlcv-1s parquet in --out-dir.",
    )
    p.add_argument("--skip-trades", action="store_true", help="Skip trades download")
    p.add_argument("--skip-ohlcv1s", action="store_true", help="Skip BATS.PITCH 1s bars and rollups")
    p.add_argument("--skip-mbp10", action="store_true", help="Skip multi-venue depth download (saves credits)")
    args = p.parse_args()

    window = SessionWindow(start_time=args.start_time, end_time=args.end_time, tz=args.tz)
    out = Path(args.out_dir)
    if args.build_derived_only:
        # Build from existing files; no API key required and no network calls.
        ohlcv1s_path = market.resolve(out, args.day, "ohlcv-1s")
        if not ohlcv1s_path.exists():
            raise FileNotFoundError(f"Missing {ohlcv1s_path}. Nothing to build from.")

        bars10s_path, bars1m_path, bars5m_path = rollup_paths(ohlcv1s_path)

        existing_10s = _existing_symbols_in_parquet(bars10s_path) if bars10s_path.exists() else set()
        missing_10s = [s for s in args.symbols if s not in existing_10s] if not args.overwrite else list(args.symbols)
        existing_1m = _existing_symbols_in_parquet(bars1m_path) if bars1m_path.exists() else set()
        missing_1m = [s for s in args.symbols if s not in existing_1m] if not args.overwrite else list(args.symbols)
        existing_5m = _existing_symbols_in_parquet(bars5m_path) if bars5m_path.exists() else set()
        missing_5m = [s for s in args.symbols if s not in existing_5m] if not args.overwrite else list(args.symbols)

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            if args.overwrite or not bars10s_path.exists():
                build_10s_bars_from_ohlcv_1s(ohlcv1s_path, bars10s_path, tz=window.tz, symbols=args.symbols)
            elif missing_10s:
                tmp = td_path / f"{bars10s_path.stem}.new{bars10s_path.suffix}"
                build_10s_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_10s)
                _merge_parquets_concat([bars10s_path, tmp], bars10s_path)

            if args.overwrite or not bars1m_path.exists():
                build_1m_bars_from_ohlcv_1s(ohlcv1s_path, bars1m_path, tz=window.tz, symbols=args.symbols)
            elif missing_1m:
                tmp = td_path / f"{bars1m_path.stem}.new{bars1m_path.suffix}"
                build_1m_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_1m)
                _merge_parquets_concat([bars1m_path, tmp], bars1m_path)

            if args.overwrite or not bars5m_path.exists():
                build_5m_bars_from_ohlcv_1s(ohlcv1s_path, bars5m_path, tz=window.tz, symbols=args.symbols)
            elif missing_5m:
                tmp = td_path / f"{bars5m_path.stem}.new{bars5m_path.suffix}"
                build_5m_bars_from_ohlcv_1s(ohlcv1s_path, tmp, tz=window.tz, symbols=missing_5m)
                _merge_parquets_concat([bars5m_path, tmp], bars5m_path)

        print("Ensured derived bars exist for:", args.symbols)
        print(" ", bars10s_path)
        print(" ", bars1m_path)
        print(" ", bars5m_path)
    else:
        # Prefer an environment variable (don't hardcode keys in source).
        if not os.environ.get("DATABENTO_API_KEY"):
            raise RuntimeError(
                "DATABENTO_API_KEY is not set. "
                "Set it in your shell before running, e.g. `export DATABENTO_API_KEY=...`"
            )
        download_day(
            day=args.day,
            symbols=args.symbols,
            out_dir=args.out_dir,
            window=window,
            download_trades=not args.skip_trades,
            download_ohlcv1s=not args.skip_ohlcv1s,
            download_mbp10=not args.skip_mbp10,
            overwrite=args.overwrite,
        )
