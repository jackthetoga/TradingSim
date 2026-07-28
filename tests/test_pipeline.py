"""
Regression tests for the Data/ scanner + news pipeline.

These cover bugs that were silently wrong rather than loud: a float filter that could never run, a
news feed that invented catalysts on the wrong ticker, and timestamp/unit handling that quietly
corrupted values. Each test pins the specific failure mode so it cannot come back.

The vendor SDKs (databento) are not needed: the modules import them lazily.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

DATA_DIR = Path(__file__).resolve().parents[1] / "Data"
sys.path.insert(0, str(DATA_DIR))

import download_news as dn  # noqa: E402
import scan_momentum as sm  # noqa: E402

UTC = timezone.utc

BASE_FILTER_KWARGS = dict(
    min_price=1.0,
    max_price=20.0,
    min_change_pct=10.0,
    min_gap_pct=0.0,
    min_rel_vol=5.0,
    min_volume=1,
    min_dollar_vol=0.0,
)


def _universe() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "symbol": ["AAA", "BBB", "CCC"],
            "close": [5.0, 6.0, 7.0],
            "open": [4.0, 5.0, 6.0],
            "high": [6.0, 7.0, 8.0],
            "volume": [5_000_000, 6_000_000, 7_000_000],
            "change_pct": [25.0, 30.0, 20.0],
            "gap_pct": [10.0, 12.0, 9.0],
            "rel_vol": [8.0, 9.0, 7.0],
            "dollar_vol": [25e6, 36e6, 49e6],
        }
    )


# ---------------------------------------------------------------------------
# Float filter: the two-stage run_pipeline flow
# ---------------------------------------------------------------------------
def _two_stage(keep_unknown_float: bool) -> pd.DataFrame:
    """Mirror run_pipeline: a no-float pre-filter, then a float-aware pass over the survivors."""
    res = _universe()
    pre = sm.apply_filters(
        res,
        sm.MomentumFilters(max_float_shares=None, **BASE_FILTER_KWARGS),
        float_df=None,
        keep_unknown_float=True,
    )
    float_df = pd.DataFrame({"symbol": ["AAA", "BBB"], "float_shares": [8e6, 50e6]})
    return sm.apply_filters(
        pre,
        sm.MomentumFilters(max_float_shares=20_000_000, **BASE_FILTER_KWARGS),
        float_df=float_df,
        keep_unknown_float=keep_unknown_float,
    )


def test_float_filter_survives_the_no_float_prefilter():
    """
    The pre-filter stage adds an all-NA float_shares placeholder. Merging real float data on top of
    it used to produce float_shares_x/_y and raise KeyError, so `--max-float` always crashed.
    """
    final = _two_stage(keep_unknown_float=False)
    assert "float_shares" in final.columns
    assert "float_shares_x" not in final.columns
    assert "float_shares_y" not in final.columns
    assert final["symbol"].tolist() == ["AAA"]
    assert final["float_shares"].tolist() == [8e6]


def test_float_filter_keeps_unknown_when_asked():
    final = _two_stage(keep_unknown_float=True)
    # CCC has no float data; BBB is known and too large.
    assert sorted(final["symbol"]) == ["AAA", "CCC"]


def test_apply_filters_does_not_mutate_caller_frame():
    res = _universe()
    sm.apply_filters(
        res,
        sm.MomentumFilters(max_float_shares=None, **BASE_FILTER_KWARGS),
        float_df=None,
        keep_unknown_float=True,
    )
    assert "float_shares" not in res.columns


def test_float_filter_handles_object_dtype_placeholder():
    """max_float without any float data must filter cleanly, not raise on object-dtype compare."""
    res = _universe()
    out = sm.apply_filters(
        res,
        sm.MomentumFilters(max_float_shares=20_000_000, **BASE_FILTER_KWARGS),
        float_df=None,
        keep_unknown_float=True,
    )
    assert sorted(out["symbol"]) == ["AAA", "BBB", "CCC"]

    out_strict = sm.apply_filters(
        res,
        sm.MomentumFilters(max_float_shares=20_000_000, **BASE_FILTER_KWARGS),
        float_df=None,
        keep_unknown_float=False,
    )
    assert out_strict.empty


# ---------------------------------------------------------------------------
# Float CSV unit detection
# ---------------------------------------------------------------------------
def test_raw_share_counts_are_not_rescaled(tmp_path: Path):
    """
    A genuine nano-cap float (50,000 shares) must stay 50,000. Per-row scaling turned it into
    50 billion, hiding exactly the low-float names the scanner exists to find.
    """
    csv = tmp_path / "float.csv"
    csv.write_text("symbol,float_shares\nTINY,50000\nBIG,8500000\n")
    out = sm.load_float_csv(csv).set_index("symbol")["float_shares"]
    assert out["TINY"] == pytest.approx(50_000)
    assert out["BIG"] == pytest.approx(8_500_000)


def test_all_small_column_is_treated_as_millions(tmp_path: Path):
    csv = tmp_path / "float.csv"
    csv.write_text("ticker,float\nAAA,8.5\nBBB,12\n")
    out = sm.load_float_csv(csv).set_index("symbol")["float_shares"]
    assert out["AAA"] == pytest.approx(8.5e6)
    assert out["BBB"] == pytest.approx(12e6)


def test_float_csv_drops_unusable_rows(tmp_path: Path):
    csv = tmp_path / "float.csv"
    csv.write_text("symbol,float_shares\nAAA,8500000\nBAD,\nZERO,0\nAAA,9999999\n")
    out = sm.load_float_csv(csv)
    assert out["symbol"].tolist() == ["AAA"]
    assert out["float_shares"].tolist() == [8_500_000]


# ---------------------------------------------------------------------------
# News attribution
# ---------------------------------------------------------------------------
@pytest.fixture
def _no_sleep(monkeypatch):
    monkeypatch.setattr(dn.time, "sleep", lambda *_a, **_k: None)


def _stub_benzinga(monkeypatch, rows):
    """Serve `rows` on the first request, then an empty page to end pagination."""
    pages = iter([rows, []])
    monkeypatch.setattr(dn, "_http_get_json", lambda *_a, **_k: next(pages, []))


def test_untagged_article_is_not_fanned_across_symbols(monkeypatch, _no_sleep):
    """
    An article tagged only to an unrelated ticker used to be attributed to *every* requested
    symbol, fabricating a catalyst on stocks the headline was never about.
    """
    _stub_benzinga(
        monkeypatch,
        [
            {"created": "Mon, 05 Jan 2026 14:31:00 +0000", "title": "ZZZZ soars",
             "stocks": [{"name": "ZZZZ"}], "id": "1"},
            {"created": "Mon, 05 Jan 2026 14:32:00 +0000", "title": "AAA offering",
             "stocks": [{"name": "AAA"}], "id": "2"},
        ],
    )
    items = dn.fetch_benzinga(
        api_key="k",
        symbols=["AAA", "BBB"],
        start=datetime(2026, 1, 5, tzinfo=UTC),
        end=datetime(2026, 1, 6, tzinfo=UTC),
    )
    assert [(i.symbol, i.headline) for i in items] == [("AAA", "AAA offering")]


def test_single_symbol_request_attributes_untagged_article(monkeypatch, _no_sleep):
    """With one requested ticker the attribution is unambiguous, so the article is kept."""
    _stub_benzinga(
        monkeypatch,
        [{"created": "Mon, 05 Jan 2026 14:31:00 +0000", "title": "Halted: news pending",
          "stocks": [], "id": "1"}],
    )
    items = dn.fetch_benzinga(
        api_key="k",
        symbols=["AAA"],
        start=datetime(2026, 1, 5, tzinfo=UTC),
        end=datetime(2026, 1, 6, tzinfo=UTC),
    )
    assert [i.symbol for i in items] == ["AAA"]


def test_multi_ticker_article_explodes_to_each_requested_symbol(monkeypatch, _no_sleep):
    _stub_benzinga(
        monkeypatch,
        [{"created": "Mon, 05 Jan 2026 14:31:00 +0000", "title": "Sector squeeze",
          "stocks": [{"name": "AAA"}, {"name": "BBB"}, {"name": "ZZZZ"}], "id": "1"}],
    )
    items = dn.fetch_benzinga(
        api_key="k",
        symbols=["AAA", "BBB"],
        start=datetime(2026, 1, 5, tzinfo=UTC),
        end=datetime(2026, 1, 6, tzinfo=UTC),
    )
    assert sorted(i.symbol for i in items) == ["AAA", "BBB"]


def test_articles_outside_the_window_are_dropped(monkeypatch, _no_sleep):
    _stub_benzinga(
        monkeypatch,
        [
            {"created": "Mon, 05 Jan 2026 10:00:00 +0000", "title": "too early",
             "stocks": [{"name": "AAA"}], "id": "1"},
            {"created": "Mon, 05 Jan 2026 15:00:00 +0000", "title": "in window",
             "stocks": [{"name": "AAA"}], "id": "2"},
        ],
    )
    items = dn.fetch_benzinga(
        api_key="k",
        symbols=["AAA"],
        start=datetime(2026, 1, 5, 14, tzinfo=UTC),
        end=datetime(2026, 1, 5, 16, tzinfo=UTC),
    )
    assert [i.headline for i in items] == ["in window"]


# ---------------------------------------------------------------------------
# News parquet writer
# ---------------------------------------------------------------------------
def _item(ts_ns: int, symbol: str, headline: str, ident: str) -> dn.NewsItem:
    return dn.NewsItem(ts_ns=ts_ns, symbol=symbol, headline=headline, body="",
                       source="s", url="", id=ident)


def test_overwrite_only_replaces_the_fetched_symbols(tmp_path: Path):
    """One file holds the whole session, so --overwrite must not wipe other tickers' catalysts."""
    path = tmp_path / "news.2026-01-05.parquet"
    dn.write_news_parquet([_item(1, "AAA", "old", "a1"), _item(2, "BBB", "keep", "b1")],
                          path, overwrite=False)
    dn.write_news_parquet([_item(3, "AAA", "new", "a2")], path, overwrite=True, symbols=["AAA"])

    got = sorted((i.symbol, i.headline) for i in dn._read_news_parquet(path))
    assert got == [("AAA", "new"), ("BBB", "keep")]


def test_merge_dedupes_on_provider_id(tmp_path: Path):
    path = tmp_path / "news.parquet"
    dn.write_news_parquet([_item(1, "AAA", "v1", "same")], path, overwrite=False)
    dn.write_news_parquet([_item(1, "AAA", "v2", "same")], path, overwrite=False)
    rows = dn._read_news_parquet(path)
    assert [(r.symbol, r.headline) for r in rows] == [("AAA", "v2")]


def test_nanoseconds_survive_a_write_read_merge_cycle(tmp_path: Path):
    """
    Timestamps must stay exact: routing through float seconds or microsecond datetimes would
    reorder a headline against market events sharing its wire timestamp.
    """
    path = tmp_path / "news.parquet"
    exact = 1_767_623_460_123_456_789
    dn.write_news_parquet([_item(exact, "AAA", "h", "x")], path, overwrite=True)
    assert dn._read_news_parquet(path)[0].ts_ns == exact

    dn.write_news_parquet([_item(exact + 1, "BBB", "h2", "y")], path, overwrite=False)
    assert sorted(r.ts_ns for r in dn._read_news_parquet(path)) == [exact, exact + 1]


def test_rows_are_written_in_timestamp_order(tmp_path: Path):
    path = tmp_path / "news.parquet"
    dn.write_news_parquet(
        [_item(30, "AAA", "third", "c"), _item(10, "AAA", "first", "a"), _item(20, "AAA", "second", "b")],
        path,
        overwrite=True,
    )
    assert [r.headline for r in dn._read_news_parquet(path)] == ["first", "second", "third"]


def test_failed_write_leaves_no_temp_file_behind(tmp_path: Path, monkeypatch):
    path = tmp_path / "news.parquet"
    dn.write_news_parquet([_item(1, "AAA", "good", "a")], path, overwrite=True)

    monkeypatch.setattr(dn.pq, "write_table", lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError):
        dn.write_news_parquet([_item(2, "AAA", "bad", "b")], path, overwrite=True)

    # The good file is intact and no partial temp file is left in the directory.
    assert [r.headline for r in dn._read_news_parquet(path)] == ["good"]
    assert [p.name for p in tmp_path.iterdir()] == ["news.parquet"]


# ---------------------------------------------------------------------------
# Timestamp helper
# ---------------------------------------------------------------------------
def test_dt_to_ns_is_exact_and_utc_anchored():
    assert dn._dt_to_ns(datetime(1970, 1, 1, tzinfo=UTC)) == 0
    assert dn._dt_to_ns(datetime(2026, 1, 5, 14, 30, tzinfo=UTC)) == 1_767_623_400_000_000_000
    # Naive input is treated as UTC.
    assert dn._dt_to_ns(datetime(2026, 1, 5, 14, 30)) == 1_767_623_400_000_000_000


def test_et_to_utc_respects_dst():
    winter = dn._et_to_utc("2026-01-05", "09:30:00", "America/New_York")
    summer = dn._et_to_utc("2026-07-06", "09:30:00", "America/New_York")
    assert winter.hour == 14  # EST = UTC-5
    assert summer.hour == 13  # EDT = UTC-4


def test_parse_iso_handles_provider_formats():
    assert dn._parse_iso_to_ns("2026-01-05T14:30:00Z") == 1_767_623_400_000_000_000
    assert dn._parse_iso_to_ns("Mon, 05 Jan 2026 09:30:00 -0500") == 1_767_623_400_000_000_000
    assert dn._parse_iso_to_ns("") is None
    assert dn._parse_iso_to_ns("not a date") is None
