"""
Chart bars must be built from the same trade tape that drives the live bar during playback.

The vendor EQUS.MINI OHLCV files only count a few venues (~3-5% of the consolidated tape), so a seek
("Next setup", +1m, ...) replaced tape-sized bars with near-empty ones and volume collapsed.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict

NS = 1_000_000_000


def test_bars_aggregate_every_print_into_its_bucket(sim: Dict[str, Any]) -> None:
    ts = [0, 1 * NS, 59 * NS, 60 * NS, 61 * NS, 185 * NS]
    px = [10.0, 11.0, 9.5, 12.0, 12.5, 13.0]
    sz = [100, 200, 300, 50, 50, 7]
    t, o, h, lo, c, v = sim["_bars_from_tape"](ts, px, sz, 60 * NS)
    assert t == [0, 60 * NS, 180 * NS]
    assert o == [10.0, 12.0, 13.0]
    assert h == [11.0, 12.5, 13.0]
    assert lo == [9.5, 12.0, 13.0]
    assert c == [9.5, 12.5, 13.0]
    assert v == [600, 100, 7]


def test_unusable_prints_are_ignored(sim: Dict[str, Any]) -> None:
    assert sim["_bars_from_tape"]([], [], [], NS) is None
    assert sim["_bars_from_tape"]([0, 1], [0.0, float("nan")], [5, 5], NS) is None
    t, *_rest, v = sim["_bars_from_tape"]([0, 1], [10.0, 10.0], [0, 5], NS)
    assert v == [5]


def test_live_partial_candle_stops_before_the_playhead(sim: Dict[str, Any]) -> None:
    """The stream resumes with prints at ts >= playhead; the seeded bar must not double count them."""
    tf_ns = 60 * NS
    trd_ts = [0, 10 * NS, 30 * NS, 60 * NS + 1, 60 * NS + 5 * NS, 60 * NS + 20 * NS]
    trd_px = [1.0, 1.0, 1.0, 5.0, 6.0, 99.0]
    trd_sz = [1, 1, 1, 10, 20, 1000]
    day = sim["LoadedDay"](
        symbol="AAA", day="2025-09-03", data_dir=Path("."), tz_name="America/New_York", tf="1m",
        mbp_ts=[], bid_px=[], bid_sz=[], ask_px=[], ask_sz=[],
        trd_ts=trd_ts, trd_px=trd_px, trd_sz=trd_sz,
        ohl_ts=[], ohl_o=[], ohl_h=[], ohl_l=[], ohl_c=[], ohl_v=[],
    )
    live = sim["_live_partial_candle"](day, 60 * NS + 20 * NS)
    assert live == {"t": tf_ns, "o": 5.0, "h": 6.0, "l": 5.0, "c": 6.0, "v": 30}
    # Playhead exactly on the bucket open: nothing has printed in this bar yet.
    assert sim["_live_partial_candle"](day, 60 * NS) is None
