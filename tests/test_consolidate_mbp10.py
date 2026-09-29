"""
Regression tests for multi-venue MBP-10 consolidation.

The bug being locked out: `download_day_databento.py` combined per-venue MBP-10 files by
concatenating rows, producing venue 1's whole session followed by venue 2's and then venue 3's. The
Simulator treats `mbp_ts` as sorted -- `_book_at_or_before` does `_bisect_right(day.mbp_ts, ts_ns)`
-- so that layout made every book lookup past the first venue boundary meaningless, and it silently
returned book state from the wrong hours of the day.

Sortedness alone is not the invariant worth testing. Interleaving three venues' snapshots in
timestamp order would be sorted and still wrong, because the ladder would flicker between three
separate books instead of showing one merged one. So these tests assert the consolidation semantics:
resting size at equal prices sums across venues, and only the best `depth` distinct prices survive.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Data"))

from consolidate_mbp10 import (  # noqa: E402
    BOOK_DEPTH,
    MBP10_SCHEMA,
    consolidate,
    consolidate_events,
    detect_runs,
    split_runs,
    verify,
)

NS = 1_000_000_000
Level = Tuple[float, int]


# ----------------------------------------------------------------------------------------------
# Fixture helpers
# ----------------------------------------------------------------------------------------------


def _write_venue(path: Path, rows: Sequence[Tuple[int, str, List[Level], List[Level]]]) -> None:
    """Write one venue's MBP-10 snapshots in the exact schema Databento produces."""
    cols: Dict[str, list] = {"ts_event": [], "symbol": []}
    for i in range(BOOK_DEPTH):
        for pre in ("bid_px_", "bid_sz_", "ask_px_", "ask_sz_"):
            cols[f"{pre}{i:02d}"] = []

    for ts, sym, bids, asks in rows:
        cols["ts_event"].append(ts)
        cols["symbol"].append(sym)
        for i in range(BOOK_DEPTH):
            b = bids[i] if i < len(bids) else (None, 0)
            a = asks[i] if i < len(asks) else (None, 0)
            cols[f"bid_px_{i:02d}"].append(b[0])
            cols[f"bid_sz_{i:02d}"].append(b[1])
            cols[f"ask_px_{i:02d}"].append(a[0])
            cols[f"ask_sz_{i:02d}"].append(a[1])

    arrays = []
    for name in MBP10_SCHEMA.names:
        if name == "ts_event":
            arrays.append(pa.array(cols[name], type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")))
        else:
            arrays.append(pa.array(cols[name], type=MBP10_SCHEMA.field(name).type))
    pq.write_table(pa.Table.from_arrays(arrays, schema=MBP10_SCHEMA), path)


def _read_book(path: Path, symbol: str) -> List[Tuple[int, List[Level], List[Level]]]:
    tab = pq.read_table(path, filters=[("symbol", "=", symbol)])
    out = []
    ts = tab["ts_event"].cast(pa.int64()).to_pylist()
    for r in range(tab.num_rows):
        bids = [
            (tab[f"bid_px_{i:02d}"][r].as_py(), tab[f"bid_sz_{i:02d}"][r].as_py())
            for i in range(BOOK_DEPTH)
        ]
        asks = [
            (tab[f"ask_px_{i:02d}"][r].as_py(), tab[f"ask_sz_{i:02d}"][r].as_py())
            for i in range(BOOK_DEPTH)
        ]
        out.append((ts[r], [x for x in bids if x[1] > 0], [x for x in asks if x[1] > 0]))
    return out


def _events(rows):
    """Pack (ts, venue, bids, asks) tuples into the array form consolidate_events expects."""
    n = len(rows)
    bid_px = np.full((n, BOOK_DEPTH), np.nan)
    ask_px = np.full((n, BOOK_DEPTH), np.nan)
    bid_sz = np.zeros((n, BOOK_DEPTH), dtype=np.int64)
    ask_sz = np.zeros((n, BOOK_DEPTH), dtype=np.int64)
    ts = np.array([r[0] for r in rows], dtype=np.int64)
    ven = np.array([r[1] for r in rows], dtype=np.int16)
    for j, (_, _, bids, asks) in enumerate(rows):
        for i, (p, s) in enumerate(bids):
            bid_px[j, i], bid_sz[j, i] = p, s
        for i, (p, s) in enumerate(asks):
            ask_px[j, i], ask_sz[j, i] = p, s
    return ts, ven, bid_px, bid_sz, ask_px, ask_sz


def _run(rows, *, n_venues, depth=BOOK_DEPTH):
    ts, ven, bpx, bsz, apx, asz = _events(rows)
    order = np.argsort(ts, kind="stable")
    return list(
        consolidate_events(ts, ven, bpx, bsz, apx, asz, order, n_venues=n_venues, depth=depth)
    )


def _loaded_day(sim, path: Path, symbol: str = "TEST"):
    """Wrap a parquet book in the real LoadedDay so Simulator helpers can be driven directly."""
    tab = pq.read_table(path, filters=[("symbol", "=", symbol)])
    ladder = lambda pre: [  # noqa: E731
        [tab[f"{pre}{i:02d}"][r].as_py() for i in range(BOOK_DEPTH)] for r in range(tab.num_rows)
    ]
    return sim["LoadedDay"](
        symbol=symbol,
        day="2026-01-01",
        data_dir=path.parent,
        tz_name="UTC",
        tf="1m",
        mbp_ts=tab["ts_event"].cast(pa.int64()).to_pylist(),
        bid_px=ladder("bid_px_"),
        bid_sz=ladder("bid_sz_"),
        ask_px=ladder("ask_px_"),
        ask_sz=ladder("ask_sz_"),
        trd_ts=[],
        trd_px=[],
        trd_sz=[],
        ohl_ts=[],
        ohl_o=[],
        ohl_h=[],
        ohl_l=[],
        ohl_c=[],
        ohl_v=[],
    )


# ----------------------------------------------------------------------------------------------
# Consolidation semantics
# ----------------------------------------------------------------------------------------------


def test_equal_prices_sum_across_venues():
    """Two venues resting at the same price form ONE level whose size is the sum."""
    out = _run(
        [
            (1 * NS, 0, [(10.00, 500)], [(10.02, 400)]),
            (2 * NS, 1, [(10.00, 200)], [(10.02, 100)]),
        ],
        n_venues=2,
    )
    _, bids, asks = out[-1]
    assert bids == [(10.00, 700)]
    assert asks == [(10.02, 500)]


def test_distinct_prices_interleave_by_price_not_by_venue():
    out = _run(
        [
            (1 * NS, 0, [(10.00, 100), (9.98, 100)], [(10.05, 100)]),
            (2 * NS, 1, [(9.99, 100), (9.97, 100)], [(10.04, 100)]),
        ],
        n_venues=2,
    )
    _, bids, asks = out[-1]
    assert [p for p, _ in bids] == [10.00, 9.99, 9.98, 9.97]
    assert [p for p, _ in asks] == [10.04, 10.05]


def test_venue_book_persists_until_that_venue_reports_again():
    """A venue's resting orders do not disappear because another venue printed."""
    out = _run(
        [
            (1 * NS, 0, [(10.00, 500)], [(10.02, 400)]),
            (2 * NS, 1, [(9.99, 300)], [(10.03, 200)]),
            (3 * NS, 1, [(9.99, 111)], [(10.03, 222)]),
        ],
        n_venues=2,
    )
    _, bids, _ = out[-1]
    assert bids == [(10.00, 500), (9.99, 111)], "venue 0's 10.00 bid must survive venue 1's updates"


def test_venue_can_clear_its_own_book():
    out = _run(
        [
            (1 * NS, 0, [(10.00, 500)], [(10.02, 400)]),
            (2 * NS, 1, [(9.99, 300)], [(10.03, 200)]),
            (3 * NS, 0, [], []),
        ],
        n_venues=2,
    )
    _, bids, asks = out[-1]
    assert bids == [(9.99, 300)]
    assert asks == [(10.03, 200)]


def test_depth_cap_keeps_best_prices_after_merging():
    """
    The cap must be applied to the MERGED ladder, not per venue. Two venues each showing 10 levels
    can produce up to 20 distinct prices; the survivors must be the 10 best overall.
    """
    v0 = [(10.00 - 0.02 * i, 100) for i in range(BOOK_DEPTH)]
    v1 = [(9.99 - 0.02 * i, 100) for i in range(BOOK_DEPTH)]
    out = _run([(1 * NS, 0, v0, []), (2 * NS, 1, v1, [])], n_venues=2)
    _, bids, _ = out[-1]
    assert len(bids) == BOOK_DEPTH
    expected = sorted({round(p, 2) for p, _ in v0 + v1}, reverse=True)[:BOOK_DEPTH]
    assert [round(p, 2) for p, _ in bids] == expected


def test_unchanged_top_of_book_emits_no_row():
    """A venue update below the consolidated cutoff is invisible downstream; don't inflate the file."""
    deep = [(10.00, 100)] + [(9.00 - 0.01 * i, 100) for i in range(BOOK_DEPTH - 1)]
    out = _run(
        [
            (1 * NS, 0, deep, [(10.10, 100)]),
            (2 * NS, 1, [(8.00, 100)], []),  # 8.00 sits below venue 0's 10th bid level
        ],
        n_venues=2,
    )
    assert len(out) == 1, f"a level below the cutoff must not emit a row, got {len(out)}"


def test_ladders_are_monotonic_and_never_size_without_price():
    rows = []
    rng = np.random.default_rng(11)
    for t in range(300):
        v = t % 3
        mid = 10.0 + rng.normal(0, 0.05)
        bids = [(round(mid - 0.01 * (i + 1), 2), int(rng.integers(1, 900))) for i in range(BOOK_DEPTH)]
        asks = [(round(mid + 0.01 * (i + 1), 2), int(rng.integers(1, 900))) for i in range(BOOK_DEPTH)]
        rows.append(((t + 1) * NS, v, bids, asks))
    for _, bids, asks in _run(rows, n_venues=3):
        bp = [p for p, _ in bids]
        ap = [p for p, _ in asks]
        assert bp == sorted(bp, reverse=True)
        assert ap == sorted(ap)
        assert len(set(bp)) == len(bp), "duplicate bid price means venues were not merged"
        assert len(set(ap)) == len(ap)
        assert all(s > 0 for _, s in bids + asks)


# ----------------------------------------------------------------------------------------------
# Recovering venues from an already-concatenated file
# ----------------------------------------------------------------------------------------------


def test_split_runs_finds_venue_boundaries():
    ts = np.array([10, 20, 30, 10, 25, 15, 35, 40], dtype=np.int64)
    assert split_runs(ts).tolist() == [0, 0, 0, 1, 1, 2, 2, 2]


def test_split_runs_handles_sorted_and_degenerate_input():
    assert split_runs(np.array([1, 2, 3], dtype=np.int64)).tolist() == [0, 0, 0]
    assert split_runs(np.array([5], dtype=np.int64)).tolist() == [0]
    assert split_runs(np.array([], dtype=np.int64)).tolist() == []


def test_repair_of_concatenated_file_matches_consolidating_the_venues_directly(tmp_path):
    """
    The two entry points must agree. Consolidating three venue files, versus consolidating the
    row-concatenated blob those files produce, has to yield an identical book -- otherwise repairing
    historical captures would not reproduce what a fresh download now builds.
    """
    venues = []
    rng = np.random.default_rng(5)
    for v in range(3):
        rows = []
        for t in range(200):
            mid = 20.0 + rng.normal(0, 0.1)
            rows.append(
                (
                    (t * 100 + v) * NS // 100,
                    "TEST",
                    [(round(mid - 0.01 * (i + 1), 2), int(rng.integers(1, 500))) for i in range(4)],
                    [(round(mid + 0.01 * (i + 1), 2), int(rng.integers(1, 500))) for i in range(4)],
                )
            )
        p = tmp_path / f"venue{v}.parquet"
        _write_venue(p, rows)
        venues.append((p, rows))

    from_venues = tmp_path / "from_venues.parquet"
    consolidate([p for p, _ in venues], from_venues, quiet=True)

    concat = tmp_path / "concat.parquet"
    _write_venue(concat, [r for _, rows in venues for r in rows])
    assert detect_runs(concat) == {"TEST": 3}, "fixture must reproduce the concatenation bug"

    repaired = tmp_path / "repaired.parquet"
    consolidate([concat], repaired, from_runs=True, quiet=True)

    assert _read_book(repaired, "TEST") == _read_book(from_venues, "TEST")


def test_output_is_sorted_and_schema_matches_databento(tmp_path):
    rows = [((t % 50) * NS, "TEST", [(10.0, 100)], [(10.1, 100)]) for t in range(50)]
    src = tmp_path / "v.parquet"
    _write_venue(src, [((t) * NS, "TEST", [(10.0 + t * 0.01, 100)], [(11.0, 100)]) for t in range(50)])
    out = tmp_path / "out.parquet"
    consolidate([src], out, quiet=True)

    assert verify(out)
    assert pq.ParquetFile(out).schema_arrow == MBP10_SCHEMA

    ts = pq.read_table(out)["ts_event"].cast(pa.int64()).to_numpy()
    assert (np.diff(ts) >= 0).all()


def test_multiple_symbols_stay_contiguous_and_each_sorted(tmp_path):
    """
    The Simulator reads one symbol at a time with predicate pushdown, which preserves file order, so
    per-symbol ascending order is the real requirement.
    """
    venues = []
    for v in range(3):
        rows = []
        for sym in ("AAA", "BBB", "CCC"):
            for t in range(40):
                rows.append(((t * 10 + v) * NS, sym, [(5.0 + t * 0.01, 100)], [(9.0, 100)]))
        p = tmp_path / f"v{v}.parquet"
        _write_venue(p, rows)
        venues.append(p)

    out = tmp_path / "out.parquet"
    consolidate(venues, out, quiet=True)

    tab = pq.read_table(out)
    syms = tab["symbol"].to_pylist()
    assert sorted(set(syms)) == ["AAA", "BBB", "CCC"]
    # contiguous blocks
    blocks = [s for i, s in enumerate(syms) if i == 0 or syms[i - 1] != s]
    assert len(blocks) == len(set(blocks)), f"symbol blocks are interleaved: {blocks}"
    for sym in ("AAA", "BBB", "CCC"):
        ts = pq.read_table(out, filters=[("symbol", "=", sym)])["ts_event"].cast(pa.int64()).to_numpy()
        assert (np.diff(ts) >= 0).all()


# ----------------------------------------------------------------------------------------------
# The Simulator-facing invariant that the bug actually broke
# ----------------------------------------------------------------------------------------------


SPAN_S = 1200
VENUE_EVERY = (1, 7, 53)


def _venue_rows(v: int, *, every: int):
    """
    Venue `v` quotes every `every` seconds over a shared span, with a steadily rising price so the
    book at any instant is identifiable. Venues get different densities on purpose: in the real
    captures the three blocks had very different row counts (564k/500k/283k), which is what makes a
    bisect over concatenated runs land at the wrong offset.
    """
    return [
        (t * NS, "TEST", [(round(10.0 + t * 0.001, 4), 100 * (v + 1))], [(round(60.0 + v, 4), 50)])
        for t in range(v, SPAN_S, every)
    ]


@pytest.fixture
def venue_files(tmp_path) -> List[Path]:
    paths = []
    for v, every in enumerate(VENUE_EVERY):
        p = tmp_path / f"v{v}.parquet"
        _write_venue(p, _venue_rows(v, every=every))
        paths.append(p)
    return paths


def _expected_bids(probe_s: int) -> List[Level]:
    """Ground truth: each venue's last quote at or before probe_s, summed where prices coincide."""
    acc: Dict[float, int] = {}
    for v, every in enumerate(VENUE_EVERY):
        quoted = [t for t in range(v, SPAN_S, every) if t <= probe_s]
        if not quoted:
            continue
        price = round(10.0 + quoted[-1] * 0.001, 4)
        acc[price] = acc.get(price, 0) + 100 * (v + 1)
    return [(p, acc[p]) for p in sorted(acc, reverse=True)]


def test_bisect_book_lookup_is_correct_after_consolidation(tmp_path, sim, venue_files):
    """
    Drive the real `_book_at_or_before` and assert the book matches independently-derived truth.

    The densest venue quotes every second, so a correct lookup is never more than a second stale.
    """
    good = tmp_path / "consolidated.parquet"
    consolidate(venue_files, good, quiet=True)
    day = _loaded_day(sim, good)

    for probe_s in range(10, SPAN_S, 37):
        ts_ns = probe_s * NS
        found_ts, book = sim["_book_at_or_before"](day, ts_ns)
        assert found_ts is not None
        assert found_ts <= ts_ns, f"book at {probe_s}s came from the future"
        assert ts_ns - found_ts <= 1 * NS, f"book at {probe_s}s stale by {(ts_ns - found_ts) / NS:.1f}s"

        live = [(p, s) for p, s in book["bids"] if s > 0]
        assert live == _expected_bids(probe_s), f"book at {probe_s}s is {live}"
        # A single-venue view would show only the densest venue's 100 shares.
        assert sum(s for _, s in live) == 600


def test_concatenated_file_returns_the_wrong_book(tmp_path, sim, venue_files):
    """
    Guard the guard: the row-concatenated layout must actually produce wrong answers, otherwise the
    test above proves nothing. Ground truth is the consolidated file, whose semantics the tests
    further up pin down independently.
    """
    good = tmp_path / "consolidated.parquet"
    consolidate(venue_files, good, quiet=True)

    bad = tmp_path / "concat.parquet"
    _write_venue(bad, [r for v, every in enumerate(VENUE_EVERY) for r in _venue_rows(v, every=every)])

    truth = _loaded_day(sim, good)
    broken = _loaded_day(sim, bad)
    assert any(b < a for a, b in zip(broken.mbp_ts, broken.mbp_ts[1:])), "fixture is not concatenated"
    assert detect_runs(bad) == {"TEST": 3}

    disagreements = 0
    for probe_s in range(10, SPAN_S, 37):
        ts_ns = probe_s * NS
        t_ts, t_book = sim["_book_at_or_before"](truth, ts_ns)
        b_ts, b_book = sim["_book_at_or_before"](broken, ts_ns)
        if b_ts != t_ts or b_book["bids"] != t_book["bids"]:
            disagreements += 1
    assert disagreements > 0, "concatenated layout should have produced incorrect book lookups"
