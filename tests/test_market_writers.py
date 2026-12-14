"""Daily writer checks. All feeds and the clean exporter are synthetic."""
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Data"))

import backfill_bars_from_trades as backfill
import download_day_databento as dl
import market_files as market
import record_ibkr as ib
import run_pipeline as pipeline

DAY = "2026-01-05"


def _tape(path):
    pq.write_table(pa.table({"symbol": ["ABC"], "ts_event": [1_000_000_000],
                             "price": [3.25], "size": [120]}), path)


@pytest.mark.parametrize("day,dataset", [("2024-06-28", "XNAS.ITCH"), (DAY, "XNAS.BASIC")])
def test_download_and_resume(tmp_path, monkeypatch, day, dataset):
    requests = []

    def fake_fetch(client, *, dataset, schema, out_path, **kwargs):
        requests.append((dataset, schema))
        if schema == market.TAPE:
            _tape(out_path)
        elif schema == market.BOOK:
            row = {"ts_event": 1_000_000_000, "symbol": "ABC", "bid_px_00": 3.2,
                   "ask_px_00": 3.3, "bid_sz_00": 10, "ask_sz_00": 10}
            for col in ib.BID_SZ_COLS + ib.ASK_SZ_COLS:
                row.setdefault(col, 0)
            pq.write_table(pa.Table.from_pylist([row], schema=ib.MBP10_SCHEMA), out_path)
        else:
            row = {"ts_event": 1_000_000_000, "symbol": "ABC", "volume": 10,
                   "open": 3.25, "high": 3.25, "low": 3.25, "close": 3.25}
            pq.write_table(pa.Table.from_pylist([row], schema=ib.OHLCV_1S_SCHEMA), out_path)

    monkeypatch.setattr(dl, "_require_databento", lambda: SimpleNamespace(Historical=object))
    monkeypatch.setattr(dl, "fetch_to_parquet", fake_fetch)
    dl.download_day(day=day, symbols=["ABC"], out_dir=tmp_path)
    assert requests == [(dataset, market.TAPE), ("BATS.PITCH", "ohlcv-1s"),
                        *((venue, market.BOOK) for venue in dl.DEPTH_DATASETS)]
    tape = market.resolve(tmp_path, day, market.TAPE)
    assert market.parse(tape).source == "DATABENTO." + dataset.replace(".", "_")
    assert market.parse(market.resolve(tmp_path, day, market.BOOK)).source == market.DEPTH
    for kind in market.BARS:
        assert market.parse(market.resolve(tmp_path, day, kind)).source == "DATABENTO.BATS_PITCH"
    alias = tmp_path / market.filename(day, market.TAPE)
    alias.symlink_to(tape.name)
    requests.clear()
    dl.download_day(day=day, symbols=["ABC"], out_dir=tmp_path)
    assert not requests
    assert alias.samefile(tape)
    assert len(market.discover(tmp_path)) == 6


def test_download_preflights_all_sources(tmp_path, monkeypatch):
    market.resolve(tmp_path, DAY, market.BOOK, source="IBKR.DEPTH").touch()
    monkeypatch.setattr(dl, "_require_databento", lambda: pytest.fail("SDK must not be used"))
    with pytest.raises(ValueError):
        dl.download_day(day=DAY, symbols=["ABC"], out_dir=tmp_path, overwrite=True)
    with pytest.raises(ValueError):
        dl.fetch_mbp10_multi_venue_combined(None, day=DAY, out_dir=tmp_path, symbols=["ABC"],
                                           start=None, end=None, datasets=["EDGX.PITCH"])


def test_backfill_mixed_layout_and_force_guard(tmp_path):
    market.resolve(tmp_path, DAY, market.BOOK).touch()
    tape = market.resolve(tmp_path, DAY, market.TAPE, source="DATABENTO.XNAS_BASIC")
    _tape(tape)
    (tmp_path / market.filename(DAY, market.TAPE)).symlink_to(tape.name)
    assert backfill.replayable_days(tmp_path) == [DAY]
    assert backfill.backfill_day(tmp_path, DAY) == ["1s", "10s", "1m", "5m"]
    assert backfill.backfill_day(tmp_path, DAY) == []
    for kind in market.BARS:
        assert market.parse(market.resolve(tmp_path, DAY, kind)).source == "DERIVED.TRADES"
    src = market.resolve(tmp_path, DAY, "ohlcv-1s")
    vendor = src.rename(tmp_path / market.filename(DAY, "ohlcv-1s", "DATABENTO.BATS_PITCH"))
    before = vendor.read_bytes()
    with pytest.raises(ValueError):
        backfill.backfill_day(tmp_path, DAY, force=True)
    assert vendor.read_bytes() == before


def test_build_derived_only_legacy_input(tmp_path):
    tape = market.resolve(tmp_path, DAY, market.TAPE)
    _tape(tape)
    src = market.resolve(tmp_path, DAY, "ohlcv-1s")
    dl.build_ohlcv_1s_from_trades(tape, src)
    script = Path(dl.__file__).resolve()
    subprocess.run([sys.executable, "-B", str(script), "--day", DAY, "--symbols", "ABC",
                    "--build-derived-only", "--out-dir", str(tmp_path)], cwd=tmp_path, check=True)
    for kind in market.BARS[1:]:
        assert market.parse(market.resolve(tmp_path, DAY, kind)).source == "DERIVED.BARS"


@pytest.mark.parametrize("smart,source", [(True, "IBKR.SMARTDEPTH"), (False, "IBKR.DEPTH")])
def test_recorder_recovers_original_subscription(tmp_path, smart, source):
    rec = ib.SymbolRecorder("ABC", tmp_path / ib.SPOOL_DIRNAME / DAY, smart_depth=smart)
    rec.on_book(1_000_000_000, [ib._FakeLevel(3.2, 10)], [ib._FakeLevel(3.3, 10)])
    rec.on_trade(1_500_000_000, 1_000_000_000, 3.25, 10, "NASDAQ")
    rec.close()
    for _ in range(2):
        ib.main(["--finalize-only", "--out-dir", str(tmp_path), "--day", DAY])
    assert market.parse(market.resolve(tmp_path, DAY, market.BOOK)).source == source
    assert market.parse(market.resolve(tmp_path, DAY, market.TAPE)).source == "IBKR.ALLLAST"
    for kind in market.BARS:
        assert market.parse(market.resolve(tmp_path, DAY, kind)).source == "IBKR.TRADES"
    assert len(market.discover(tmp_path)) == 6
    assert all(pq.ParquetFile(p).metadata.num_rows == 1 for _, _, p in market.discover(tmp_path))


def test_recorder_rejects_mixed_subscriptions_and_cross_publisher_writes(tmp_path):
    spool = tmp_path / ib.SPOOL_DIRNAME / DAY
    for symbol, smart in (("ABC", True), ("XYZ", False)):
        rec = ib.SymbolRecorder(symbol, spool, smart_depth=smart)
        rec.on_book(1_000_000_000, [ib._FakeLevel(3.2, 10)], [ib._FakeLevel(3.3, 10)])
        rec.on_trade(1_500_000_000, 1_000_000_000, 3.25, 10, "NASDAQ")
        rec.close()
    with pytest.raises(ValueError, match="Conflicting IBKR"):
        ib.finalize(tmp_path, DAY)
    assert not market.discover(tmp_path)
    vendor = market.resolve(tmp_path, DAY, "ohlcv-5m", source="DATABENTO.BATS_PITCH")
    vendor.write_bytes(b"prior")
    with pytest.raises(ValueError):
        ib.finalize(tmp_path, DAY, ["ABC"])
    assert vendor.read_bytes() == b"prior"
    assert len(market.discover(tmp_path)) == 1


def test_clean_refresh_keeps_previous_tape_until_success(tmp_path):
    book = market.resolve(tmp_path, DAY, market.BOOK, source=market.DEPTH)
    book.touch()
    tape = market.resolve(tmp_path, DAY, market.TAPE, source="DATABENTO.XNAS_BASIC")
    _tape(tape)
    clean = tmp_path / "clean"
    clean.mkdir()
    prior = clean / tape.name
    prior.write_bytes(b"prior")
    alias = clean / market.filename(DAY, market.TAPE)
    alias.symlink_to(prior.name)
    script = tmp_path / "tools" / "export_clean_tape.py"
    script.parent.mkdir()
    script.write_text("raise SystemExit(1)")
    with pytest.raises(subprocess.CalledProcessError):
        pipeline.export_clean_tape(tmp_path, DAY, tmp_path)
    assert prior.read_bytes() == b"prior" and alias.samefile(prior)
    script.write_text(
        "import sys, pathlib\n"
        "src = pathlib.Path(sys.argv[sys.argv.index('--src') + 1])\n"
        "clean = src / 'clean'\n"
        "clean.mkdir()\n"
        "tape = next(src.glob('*.trades.parquet'))\n"
        "book = next(src.glob('*.mbp-10.parquet'))\n"
        "(clean / book.name).symlink_to(book)\n"
        "(clean / tape.name).write_bytes(tape.read_bytes())\n"
    )
    pipeline.export_clean_tape(tmp_path, DAY, tmp_path)
    assert alias.is_symlink() and alias.read_bytes() == tape.read_bytes()
    alias.unlink()
    pipeline.export_clean_tape(tmp_path, DAY, tmp_path)
    assert set(clean.iterdir()) == {prior, clean / book.name}
    assert (clean / book.name).samefile(book)
