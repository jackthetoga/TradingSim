"""
Regression tests for higher-timeframe bar construction.

The headline invariant is simple and was silently violated: every bar must satisfy
low <= open <= high and low <= close <= high. It broke because open/close were read from two
independently-joined pyarrow tables and assumed to be row-aligned with a third, which only holds
below roughly 32k rows -- so small files passed and realistic ones would not have.

The fixture is deliberately sized ABOVE that threshold. A small fixture cannot catch this bug.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Data"))

from download_day_databento import build_bars_from_ohlcv_1s  # noqa: E402

NS = 1_000_000_000


def _write_1s_fixture(path: Path, *, n_symbols: int, n_seconds: int, base_ts: int = 0) -> None:
    """
    One 1s row per (symbol, second). Each symbol occupies its own disjoint price band, so any
    cross-symbol contamination in the output is unmistakable rather than plausible-looking.
    """
    symbols: list[str] = []
    ts: list[int] = []
    o: list[float] = []
    h: list[float] = []
    lo: list[float] = []
    c: list[float] = []
    v: list[int] = []

    for s in range(n_symbols):
        sym = f"SYM{s:03d}"
        band = 100.0 + s * 1000.0  # disjoint bands, 1000 apart
        for i in range(n_seconds):
            symbols.append(sym)
            ts.append(base_ts + i * NS)
            # Within a second: open = band + i/1000, close a hair above, high/low bracket both.
            op = band + i / 1000.0
            cl = op + 0.05
            symbols_open = op
            o.append(symbols_open)
            c.append(cl)
            h.append(max(op, cl) + 0.10)
            lo.append(min(op, cl) - 0.10)
            v.append(100 + i)

    table = pa.table(
        {
            "symbol": pa.array(symbols, pa.string()),
            "ts_event": pa.array(ts, pa.timestamp("ns", tz="UTC")),
            "open": pa.array(o, pa.float64()),
            "high": pa.array(h, pa.float64()),
            "low": pa.array(lo, pa.float64()),
            "close": pa.array(c, pa.float64()),
            "volume": pa.array(v, pa.int64()),
        }
    )
    pq.write_table(table, path)


def _assert_ohlc_coherent(tbl: pa.Table) -> None:
    o = tbl["open"].to_pylist()
    h = tbl["high"].to_pylist()
    lo = tbl["low"].to_pylist()
    c = tbl["close"].to_pylist()
    bad = [
        i
        for i in range(len(o))
        if o[i] is None or not (lo[i] <= o[i] <= h[i]) or not (lo[i] <= c[i] <= h[i])
    ]
    assert not bad, (
        f"{len(bad)}/{len(o)} bars have impossible OHLC. "
        f"First offender: open={o[bad[0]]} high={h[bad[0]]} low={lo[bad[0]]} close={c[bad[0]]}"
    )


@pytest.mark.parametrize("freq,bucket_sec", [("10s", 10), ("1min", 60), ("5min", 300)])
def test_small_input_produces_coherent_bars(tmp_path: Path, freq: str, bucket_sec: int) -> None:
    src = tmp_path / "in.parquet"
    _write_1s_fixture(src, n_symbols=3, n_seconds=600)
    out = build_bars_from_ohlcv_1s(src, tmp_path / f"out-{freq}.parquet", freq=freq)
    tbl = pq.read_table(out)
    assert tbl.num_rows == 3 * (600 // bucket_sec)
    _assert_ohlc_coherent(tbl)


def test_large_multi_symbol_input_does_not_scramble_open_close(tmp_path: Path) -> None:
    """40 symbols x 12,600s of 10s bars = 50,400 output rows, well past the join-order threshold."""
    src = tmp_path / "big.parquet"
    _write_1s_fixture(src, n_symbols=40, n_seconds=12_600)
    out = build_bars_from_ohlcv_1s(src, tmp_path / "big-10s.parquet", freq="10s")
    tbl = pq.read_table(out)
    assert tbl.num_rows == 40 * 1260
    _assert_ohlc_coherent(tbl)


def test_open_and_close_come_from_the_correct_symbol_and_bucket(tmp_path: Path) -> None:
    src = tmp_path / "in.parquet"
    _write_1s_fixture(src, n_symbols=40, n_seconds=12_600)
    out = build_bars_from_ohlcv_1s(src, tmp_path / "out.parquet", freq="10s")
    tbl = pq.read_table(out).to_pylist()

    by_key = {(r["symbol"], int(r["ts"].timestamp())): r for r in tbl}
    for s in (0, 17, 39):
        sym = f"SYM{s:03d}"
        band = 100.0 + s * 1000.0
        for bucket in (0, 500, 1259):
            row = by_key[(sym, bucket * 10)]
            first_sec = bucket * 10
            last_sec = first_sec + 9
            assert row["open"] == pytest.approx(band + first_sec / 1000.0)
            assert row["close"] == pytest.approx(band + last_sec / 1000.0 + 0.05)
            assert row["volume"] == sum(100 + i for i in range(first_sec, last_sec + 1))


def test_duplicate_source_rows_do_not_break_the_build(tmp_path: Path) -> None:
    """Merged day files can contain the same (symbol, second) twice; that must not raise."""
    src = tmp_path / "dup.parquet"
    _write_1s_fixture(src, n_symbols=2, n_seconds=120)
    base = pq.read_table(src)
    pq.write_table(pa.concat_tables([base, base]), src)

    out = build_bars_from_ohlcv_1s(src, tmp_path / "dup-10s.parquet", freq="10s")
    tbl = pq.read_table(out)
    _assert_ohlc_coherent(tbl)
    # One bar per (symbol, bucket) regardless of duplicated inputs.
    assert tbl.num_rows == 2 * 12


def test_symbol_filter_keeps_only_requested_symbols(tmp_path: Path) -> None:
    src = tmp_path / "in.parquet"
    _write_1s_fixture(src, n_symbols=5, n_seconds=120)
    out = build_bars_from_ohlcv_1s(
        src, tmp_path / "filtered.parquet", freq="10s", symbols=["SYM001", "SYM003"]
    )
    tbl = pq.read_table(out)
    assert set(tbl["symbol"].to_pylist()) == {"SYM001", "SYM003"}
    _assert_ohlc_coherent(tbl)


def test_unsupported_freq_is_rejected(tmp_path: Path) -> None:
    src = tmp_path / "in.parquet"
    _write_1s_fixture(src, n_symbols=1, n_seconds=60)
    with pytest.raises(ValueError, match="Unsupported freq"):
        build_bars_from_ohlcv_1s(src, tmp_path / "x.parquet", freq="3s")


def test_output_is_written_atomically_leaving_no_temp_file(tmp_path: Path) -> None:
    src = tmp_path / "in.parquet"
    _write_1s_fixture(src, n_symbols=2, n_seconds=120)
    out = build_bars_from_ohlcv_1s(src, tmp_path / "atomic.parquet", freq="10s")
    assert out.exists()
    assert not list(tmp_path.glob("*.tmp")), "temp file must be renamed, not left behind"
