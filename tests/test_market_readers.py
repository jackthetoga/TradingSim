"""Daily file readers, using only synthetic sessions under tmp_path."""
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "Simulator"))

import market_files as mf
from Data import consolidate_mbp10, inspect_trades_parquet, list_downloaded
from DataCatalog import scan_catalog
from tools import build_ross_replays
from tools.ross_ocr import common

DAY = "2026-01-05"
TS = (common.day0(DAY) + 9 * 3600) * 10**9


@pytest.mark.parametrize("sources", [
    (None, None, None),
    (mf.DEPTH, "DATABENTO.XNAS_BASIC", "DERIVED.TRADES"),
    ("IBKR.SMARTDEPTH", "IBKR.ALLLAST", "IBKR.TRADES"),
    (None, "DATABENTO.XNAS_ITCH", "DERIVED.BARS"),
])
def test_replay_readers(tmp_path, monkeypatch, capsys, sources):
    book, tape, bars = [
        tmp_path / mf.filename(DAY, kind, source)
        for kind, source in zip((mf.BOOK, mf.TAPE, "ohlcv-1s"), sources)
    ]
    event = {"ts_event": pa.array([TS], type=pa.timestamp("ns", tz="UTC")), "symbol": ["TEST"]}
    ladder = {}
    for i in range(10):
        ladder[f"bid_px_{i:02d}"] = [4.99 - i / 100]
        ladder[f"ask_px_{i:02d}"] = [5.01 + i / 100]
        ladder[f"bid_sz_{i:02d}"] = ladder[f"ask_sz_{i:02d}"] = [100]
    pq.write_table(pa.table({**event, **ladder}), book)
    pq.write_table(pa.table({**event, "price": [5.0], "size": [100]}), tape)
    pq.write_table(pa.table({**event, "open": [5.0], "high": [5.0], "low": [5.0],
                             "close": [5.0], "volume": [100]}), bars)

    item, = scan_catalog(tmp_path)
    assert (item.symbol, item.day, item.start_ts_ns) == ("TEST", DAY, TS)
    inv, = list_downloaded.scan_inventory(tmp_path)
    assert (inv.mbp10_path, inv.trades_path, inv.ohlcv_1s_path) == tuple(map(str, (book, tape, bars)))
    assert inv.symbols == ["TEST"] and inv.has_ohlcv_1s and not inv.has_ohlcv_10s

    monkeypatch.setattr(common, "CFG", common.Config(data_dir=tmp_path))
    assert common.window(DAY, "TEST", 32400, 32401) == [(32400, 5.0, 100)]
    assert build_ross_replays.load_tape(tmp_path, DAY, "TEST")[0].tolist() == [TS]
    monkeypatch.setattr(sys, "argv", ["inspect", "--data-dir", str(tmp_path), "--day", DAY,
                                     "--symbol", "TEST", "--start-time", "09:00:00", "--end-time", "09:00:01"])
    inspect_trades_parquet.main()
    assert "rows_in_window: 1" in capsys.readouterr().out

    sim = pytest.importorskip("Simulator")
    loaded = sim._load_day("TEST", DAY, tmp_path, "America/New_York", "1s")
    assert loaded.trd_ts == loaded.mbp_ts == loaded.ohl_ts == [TS]
    assert sim._drill_tape_uncached("TEST", DAY, tmp_path).px.tolist() == [5.0]
    assert sim._drill_book_fn(tmp_path)("TEST", DAY, [TS])[0]["ask"] == 5.01


def test_partial_day_alias_and_conflicts(tmp_path):
    tape = tmp_path / mf.filename(DAY, mf.TAPE, "RCT.RECORDED")
    pq.write_table(pa.table({"symbol": ["TAPE"]}), tape)
    alias = tmp_path / mf.filename(DAY, mf.TAPE)
    alias.symlink_to(tape.name)
    (tmp_path / "news.2026-01-06.parquet").touch()
    (tmp_path / (mf.filename("2026-01-07", mf.BOOK) + ".tmp")).touch()
    inv, = list_downloaded.scan_inventory(tmp_path)
    assert inv.trades_path == str(tape) and inv.symbols == ["TAPE"]
    assert not inv.has_mbp10 and scan_catalog(tmp_path) == []

    (tmp_path / mf.filename(DAY, mf.BOOK, "RCT.RECORDED")).touch()
    for tf in ("1m", "10s"):
        path = tmp_path / mf.filename(DAY, f"ohlcv-{tf}", "DERIVED.BARS")
        pq.write_table(pa.table({"symbol": [tf], "ts": [TS]}), path)
    assert scan_catalog(tmp_path)[0].symbol == "10s"
    assert list_downloaded.scan_inventory(tmp_path)[0].symbols == ["10s"]

    alias.unlink()
    alias.touch()
    for scan in (scan_catalog, list_downloaded.scan_inventory):
        with pytest.raises(ValueError, match="Conflicting"):
            scan(tmp_path)
    with pytest.raises(ValueError, match="Conflicting"):
        build_ross_replays.load_tape(tmp_path, DAY, "TEST")


def test_repair_discovery_excludes_other_books_and_links(tmp_path):
    combined = tmp_path / mf.filename(DAY, mf.BOOK, mf.DEPTH)
    combined.touch()
    (tmp_path / mf.filename(DAY, mf.BOOK)).symlink_to(combined.name)
    legacy = tmp_path / mf.filename("2026-01-06", mf.BOOK)
    legacy.touch()
    for i, source in enumerate(("IBKR.DEPTH", "RCT.RECORDED", "DATABENTO.XNAS_ITCH"), 7):
        (tmp_path / mf.filename(f"2026-01-{i:02d}", mf.BOOK, source)).touch()
    (tmp_path / mf.filename("2026-01-10", mf.BOOK)).symlink_to(combined.name)
    linked = tmp_path / mf.filename("2026-01-11", mf.BOOK, mf.DEPTH)
    linked.touch()
    (tmp_path / mf.filename("2026-01-11", mf.BOOK)).hardlink_to(linked)
    assert consolidate_mbp10._day_files(tmp_path, for_repair=True) == {DAY: combined, "2026-01-06": legacy}
