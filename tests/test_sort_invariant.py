"""
Ascending-time invariant for on-disk market data.

Downloads merge by concatenation, so a day file built over several runs holds one sorted run per
run. Every consumer binary-searches these arrays to place the replay cursor, and a bisect over
concatenated runs does not fail loudly - it returns a wrong window, hands back more bars than were
asked for, and emits a descending timestamp that makes the charting library throw from inside its
paint pass. These tests pin both halves of the fix: the writer sorts, and the reader re-sorts
anything that slipped through.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "Data"))
sys.path.insert(0, str(ROOT / "Simulator"))

import datapaths  # noqa: E402

dl = pytest.importorskip("download_day_databento")

S = 1_000_000_000


def _write(path: Path, rows: list[tuple[str, int]], ts_col: str = "ts") -> Path:
    """Writes a minimal OHLCV-shaped parquet with the given (symbol, timestamp) rows."""
    table = pa.table({
        "symbol": [r[0] for r in rows],
        ts_col: pa.array([r[1] for r in rows], type=pa.int64()),
        "open": [1.0] * len(rows),
        "high": [2.0] * len(rows),
        "low": [0.5] * len(rows),
        "close": [1.5] * len(rows),
        "volume": [10] * len(rows),
    })
    pq.write_table(table, path)
    return path


def _read(path: Path, ts_col: str = "ts") -> list[tuple[str, int]]:
    t = pq.read_table(path)
    return list(zip(t.column("symbol").to_pylist(), t.column(ts_col).to_pylist()))


def _descents_per_symbol(rows: list[tuple[str, int]]) -> int:
    last: dict[str, int] = {}
    n = 0
    for sym, ts in rows:
        if sym in last and ts < last[sym]:
            n += 1
        last[sym] = ts
    return n


# ---------------- the writer-side guard ----------------

def test_two_concatenated_runs_are_detected_and_sorted(tmp_path: Path) -> None:
    # Exactly the shape an incremental download produces: a second run appended after the first.
    p = _write(tmp_path / "x.parquet", [
        ("IOTR", 30 * S), ("IOTR", 40 * S), ("IOTR", 50 * S),
        ("IOTR", 10 * S), ("IOTR", 20 * S),
    ])
    assert dl._sort_parquet_by_time(p) is True
    rows = _read(p)
    assert [ts for _, ts in rows] == [10 * S, 20 * S, 30 * S, 40 * S, 50 * S]


def test_an_already_sorted_file_is_left_alone(tmp_path: Path) -> None:
    p = _write(tmp_path / "x.parquet", [("IOTR", t * S) for t in (10, 20, 30)])
    before = p.read_bytes()
    assert dl._sort_parquet_by_time(p) is False
    assert p.read_bytes() == before, "a sorted file must not be rewritten"


def test_interleaved_symbols_are_not_mistaken_for_disorder(tmp_path: Path) -> None:
    # Two symbols interleaved is legal on disk; only a descent *within* one symbol is corruption.
    p = _write(tmp_path / "x.parquet", [
        ("AHMA", 10 * S), ("IOTR", 10 * S), ("AHMA", 20 * S), ("IOTR", 20 * S),
    ])
    assert dl._sort_parquet_by_time(p) is False


def test_each_symbol_ends_up_ascending_when_both_are_scrambled(tmp_path: Path) -> None:
    p = _write(tmp_path / "x.parquet", [
        ("AHMA", 30 * S), ("IOTR", 50 * S), ("AHMA", 10 * S),
        ("IOTR", 20 * S), ("AHMA", 20 * S), ("IOTR", 10 * S),
    ])
    assert dl._sort_parquet_by_time(p) is True
    assert _descents_per_symbol(_read(p)) == 0


def test_the_trades_timestamp_column_is_handled_too(tmp_path: Path) -> None:
    # Trades files name the column ts_event rather than ts; both were corrupted in practice.
    p = _write(tmp_path / "t.parquet", [("IOTR", 30 * S), ("IOTR", 10 * S)], ts_col="ts_event")
    assert dl._sort_parquet_by_time(p) is True
    assert [ts for _, ts in _read(p, "ts_event")] == [10 * S, 30 * S]


def test_no_rows_are_lost_or_duplicated_by_the_repair(tmp_path: Path) -> None:
    rows = [("IOTR", t * S) for t in (50, 10, 30, 20, 40)]
    p = _write(tmp_path / "x.parquet", rows)
    dl._sort_parquet_by_time(p)
    assert sorted(_read(p)) == sorted(rows)


# ---------------- the reader-side guard ----------------

def test_the_shipped_data_is_ascending_per_symbol() -> None:
    """The real corpus must be clean, since the reader's repair is a safety net, not a plan."""
    files = sorted(datapaths.DATABENTO_OUT.glob("*.parquet"))
    if not files:
        pytest.skip(f"no downloaded data under {datapaths.DATABENTO_OUT}")
    offenders = []
    for f in files:
        t = pq.read_table(f)
        names = t.schema.names
        col = "ts_event" if "ts_event" in names else ("ts" if "ts" in names else None)
        if col is None or "symbol" not in names:
            continue
        rows = list(zip(t.column("symbol").to_pylist(),
                        t.column(col).cast(pa.int64()).to_pylist()))
        if _descents_per_symbol(rows):
            offenders.append(f.name)
    assert not offenders, f"unsorted data files: {offenders}"
