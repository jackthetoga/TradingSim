"""
The single most important property of a replay simulator: at replay time T, nothing the user can see
may be derived from data timestamped after T.

An OHLCV row is stamped at its bucket OPEN but its high/low/close summarize the whole interval
[t, t+tf). Serving the bar whose open == T therefore revealed up to a full timeframe of future price
action. On real data (AIHS, 2025-09-03, 5m) that was a +21.5% move shown before it happened.
"""

from __future__ import annotations

from typing import Any, Dict, List

import pytest

NS = 1_000_000_000
TF_NS = {"1s": NS, "10s": 10 * NS, "1m": 60 * NS, "5m": 300 * NS}


def _make_day(sim: Dict[str, Any], tf: str, n_bars: int, start: int = 0):
    """A LoadedDay whose bars each move sharply, so any leaked bar is obvious."""
    tf_ns = TF_NS[tf]
    ts = [start + i * tf_ns for i in range(n_bars)]
    o = [10.0 + i for i in range(n_bars)]
    # Each bar's high is far above its open: if a future bar leaks, the high gives it away.
    h = [10.0 + i + 5.0 for i in range(n_bars)]
    lo = [10.0 + i - 0.5 for i in range(n_bars)]
    c = [10.0 + i + 4.0 for i in range(n_bars)]
    v = [1000 + i for i in range(n_bars)]

    return sim["LoadedDay"](
        symbol="AAA",
        day="2025-09-03",
        data_dir=__import__("pathlib").Path("."),
        tz_name="America/New_York",
        tf=tf,
        mbp_ts=[],
        bid_px=[],
        bid_sz=[],
        ask_px=[],
        ask_sz=[],
        trd_ts=[],
        trd_px=[],
        trd_sz=[],
        ohl_ts=ts,
        ohl_o=o,
        ohl_h=h,
        ohl_l=lo,
        ohl_c=c,
        ohl_v=v,
    )


@pytest.mark.parametrize("tf", ["1s", "10s", "1m", "5m"])
def test_no_bar_is_served_before_it_closes(sim, tf: str) -> None:
    day = _make_day(sim, tf, 50)
    tf_ns = TF_NS[tf]
    for i in range(1, 50):
        playhead = day.ohl_ts[i]  # exactly on a bucket boundary: the worst case
        out = sim["_candles_window"](day, day.ohl_ts[0], playhead)
        for bar in out:
            assert bar["t"] + tf_ns <= playhead, (
                f"tf={tf}: bar opening at {bar['t']} has not closed by playhead {playhead}"
            )


@pytest.mark.parametrize("tf", ["1s", "10s", "1m", "5m"])
def test_the_bar_containing_the_playhead_is_withheld(sim, tf: str) -> None:
    """The specific regression: the bar starting exactly at the playhead used to be included."""
    day = _make_day(sim, tf, 20)
    playhead = day.ohl_ts[10]
    out = sim["_candles_window"](day, day.ohl_ts[0], playhead)
    served = {b["t"] for b in out}
    assert day.ohl_ts[10] not in served, "the in-progress bar must not be served"
    assert day.ohl_ts[9] in served, "the last CLOSED bar must still be served"


@pytest.mark.parametrize("tf", ["1s", "10s", "1m", "5m"])
def test_mid_bucket_playhead_also_withholds_the_open_bar(sim, tf: str) -> None:
    day = _make_day(sim, tf, 20)
    tf_ns = TF_NS[tf]
    playhead = day.ohl_ts[10] + tf_ns // 2  # halfway through bar 10
    out = sim["_candles_window"](day, day.ohl_ts[0], playhead)
    served = {b["t"] for b in out}
    assert day.ohl_ts[10] not in served
    assert day.ohl_ts[9] in served


def test_no_future_high_can_leak_into_the_served_window(sim) -> None:
    """Every served high must be attainable from data at or before the playhead."""
    day = _make_day(sim, "1m", 30)
    playhead = day.ohl_ts[15]
    out = sim["_candles_window"](day, day.ohl_ts[0], playhead)
    max_served_high = max(b["h"] for b in out)
    # Bar 14 is the last closed bar; its high is the highest legitimately observable value.
    assert max_served_high == pytest.approx(day.ohl_h[14])
    assert max_served_high < day.ohl_h[15], "bar 15's high is in the future and must not appear"


def test_a_playhead_before_the_first_close_serves_nothing(sim) -> None:
    day = _make_day(sim, "5m", 10)
    assert sim["_candles_window"](day, day.ohl_ts[0], day.ohl_ts[0]) == []


def test_empty_series_is_handled(sim) -> None:
    day = _make_day(sim, "1s", 0)
    assert sim["_candles_window"](day, 0, 10 ** 18) == []


def test_trades_at_or_before_the_playhead_only(sim) -> None:
    day = _make_day(sim, "1s", 5)
    day = day.__class__(**{**day.__dict__, "trd_ts": [10, 20, 30, 40], "trd_px": [1.0, 2.0, 3.0, 4.0], "trd_sz": [1, 2, 3, 4]})
    out = sim["_trades_before"](day, 30)
    assert [t["ts_event"] for t in out] == [10, 20, 30]
    assert all(t["ts_event"] <= 30 for t in out)


def test_trades_limit_returns_the_most_recent(sim) -> None:
    day = _make_day(sim, "1s", 5)
    day = day.__class__(**{**day.__dict__, "trd_ts": list(range(100)), "trd_px": [1.0] * 100, "trd_sz": [1] * 100})
    out = sim["_trades_before"](day, 99, limit=10)
    assert [t["ts_event"] for t in out] == list(range(90, 100))


def test_book_before_the_feed_starts_is_empty_not_a_future_snapshot(sim) -> None:
    """
    The regression: an out-of-range request clamped to index 0 and returned the FIRST snapshot --
    timestamped after the request -- presenting future book state as the present.
    """
    day = _make_day(sim, "1s", 5)
    day = day.__class__(
        **{
            **day.__dict__,
            "mbp_ts": [1000, 2000],
            "bid_px": [[9.0] * 10, [9.1] * 10],
            "bid_sz": [[100] * 10, [110] * 10],
            "ask_px": [[9.5] * 10, [9.6] * 10],
            "ask_sz": [[100] * 10, [110] * 10],
        }
    )
    ts, book = sim["_book_at_or_before"](day, 500)  # before the first snapshot
    assert ts is None, "must not report a book timestamp from the future"
    assert all(level == [None, 0] for level in book["bids"])
    assert all(level == [None, 0] for level in book["asks"])

    # At or after the first snapshot it behaves normally.
    ts2, book2 = sim["_book_at_or_before"](day, 1500)
    assert ts2 == 1000
    assert book2["bids"][0][0] == pytest.approx(9.0)


def test_gapfilled_bars_are_flat_and_zero_volume(sim) -> None:
    ts = [0, 5 * NS]
    o, h, lo, c, v = [10.0, 12.0], [10.5, 12.5], [9.5, 11.5], [10.2, 12.2], [100, 200]
    gts, go, gh, gl, gc, gv = sim["_gapfill_ohlcv"](ts, o, h, lo, c, v, NS)
    assert gts == [i * NS for i in range(6)]
    for i in range(1, 5):  # the synthetic interior bars
        assert go[i] == gh[i] == gl[i] == gc[i] == pytest.approx(10.2), "synthetic bars must be flat at the prior close"
        assert gv[i] == 0, "synthetic bars must carry no volume"
