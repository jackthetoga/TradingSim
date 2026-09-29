"""
End-to-end API tests against the real FastAPI app.

Covers the request-validation and hardening work: path traversal, malformed parameters, the pacing
knobs that previously reached asyncio.sleep() unchecked, and script-breakout escaping in the
config JSON that gets inlined into the served page.

Skipped when fastapi/httpx are unavailable, so the suite still runs in a minimal environment.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Simulator"))

fastapi_testclient = pytest.importorskip("fastapi.testclient")
Simulator = pytest.importorskip("Simulator")


@pytest.fixture(scope="module")
def client():
    return fastapi_testclient.TestClient(Simulator.APP)


# ---------------- data_dir containment ----------------

@pytest.mark.parametrize(
    "bad_dir",
    [
        "/etc",
        "/",
        "/Users",
        "../../../../etc",
        "~/",
    ],
)
def test_data_dir_outside_allowed_roots_is_refused(client, bad_dir: str) -> None:
    r = client.get("/api/catalog", params={"data_dir": bad_dir})
    assert r.status_code == 400
    assert "allowed roots" in r.json()["detail"]


def test_data_dir_traversal_out_of_the_default_root_is_refused(client) -> None:
    r = client.get(
        "/api/snapshot",
        params={
            "symbol": "AAA",
            "day": "2025-01-02",
            "ts_ns": 0,
            "data_dir": str(Simulator.DATA_DIR_DEFAULT / ".." / ".." / ".."),
        },
    )
    assert r.status_code == 400
    assert "allowed roots" in r.json()["detail"]


def test_the_default_data_dir_is_accepted(client) -> None:
    r = client.get("/api/catalog", params={"data_dir": str(Simulator.DATA_DIR_DEFAULT)})
    assert r.status_code == 200
    assert "items" in r.json()


def test_resolve_data_dir_accepts_subdirectories_of_an_allowed_root() -> None:
    sub = Simulator.DATA_DIR_DEFAULT / "nested" / "deeper"
    assert Simulator._resolve_data_dir(str(sub)) == sub.resolve()


# ---------------- symbol / day validation ----------------

@pytest.mark.parametrize("bad_symbol", ["", "../../etc/passwd", "A" * 17, "A/B", "A;B", "A B"])
def test_malformed_symbols_are_refused(client, bad_symbol: str) -> None:
    r = client.get("/api/news", params={"symbol": bad_symbol, "day": "2025-01-02"})
    assert r.status_code == 400
    assert "symbol" in r.json()["detail"]


@pytest.mark.parametrize("bad_day", ["", "2025-1-2", "20250102", "2025-13-01", "2025-02-30", "../x"])
def test_malformed_days_are_refused(client, bad_day: str) -> None:
    r = client.get("/api/news", params={"symbol": "AAA", "day": bad_day})
    assert r.status_code == 400
    assert "day" in r.json()["detail"]


def test_a_valid_symbol_and_day_pass_validation(client) -> None:
    # No data file for this pair, so an empty news list is the expected success shape.
    r = client.get("/api/news", params={"symbol": "AAA", "day": "2025-01-02"})
    assert r.status_code == 200
    assert r.json()["items"] == []


def test_symbols_are_normalized_to_uppercase(client) -> None:
    r = client.get("/api/news", params={"symbol": "aapl", "day": "2025-01-02"})
    assert r.status_code == 200
    assert r.json()["symbol"] == "AAPL"


# ---------------- stream pacing knobs ----------------

@pytest.mark.parametrize("bad_speed", ["0", "-1", "nan", "-0.5"])
def test_non_positive_or_nan_speed_is_refused(client, bad_speed: str) -> None:
    r = client.get(
        "/api/stream",
        params={"symbol": "AAA", "day": "2025-01-02", "ts_ns": 0, "speed": bad_speed},
    )
    assert r.status_code == 400
    assert "speed" in r.json()["detail"]


def test_absurd_speed_is_refused(client) -> None:
    r = client.get(
        "/api/stream",
        params={"symbol": "AAA", "day": "2025-01-02", "ts_ns": 0, "speed": "1e9"},
    )
    assert r.status_code == 400
    assert "speed" in r.json()["detail"]


@pytest.mark.parametrize("bad_idle", ["-1", "nan"])
def test_negative_or_nan_max_idle_is_refused(client, bad_idle: str) -> None:
    r = client.get(
        "/api/stream",
        params={"symbol": "AAA", "day": "2025-01-02", "ts_ns": 0, "max_idle": bad_idle},
    )
    assert r.status_code == 400
    assert "max_idle" in r.json()["detail"]


def test_unknown_what_is_refused(client) -> None:
    r = client.get(
        "/api/stream",
        params={"symbol": "AAA", "day": "2025-01-02", "ts_ns": 0, "what": "everything"},
    )
    assert r.status_code == 400
    assert "what" in r.json()["detail"]


def test_tfs_with_no_recognized_timeframe_is_refused(client) -> None:
    r = client.get(
        "/api/stream",
        params={"symbol": "AAA", "day": "2025-01-02", "ts_ns": 0, "tfs": "7s,3h"},
    )
    assert r.status_code == 400
    assert "timeframe" in r.json()["detail"]


# ---------------- seek bounds (skip to end of data) ----------------

NS = 1_000_000_000


def _loaded_day(**overrides):
    """A minimal LoadedDay; a test overrides only the series it cares about."""
    base = dict(
        symbol="AAA",
        day="2025-01-02",
        data_dir=Path("."),
        tz_name="America/New_York",
        tf="1s",
        mbp_ts=[],
        bid_px=[],
        bid_sz=[],
        ask_px=[],
        ask_sz=[],
        trd_ts=[],
        trd_px=[],
        trd_sz=[],
        ohl_ts=[i * NS for i in range(10)],
        ohl_o=[1.0] * 10,
        ohl_h=[1.0] * 10,
        ohl_l=[1.0] * 10,
        ohl_c=[1.0] * 10,
        ohl_v=[1] * 10,
    )
    base.update(overrides)
    return Simulator.LoadedDay(**base)


def test_seekable_end_is_the_last_bar_when_the_tape_runs_past_it() -> None:
    """
    The bug this guards: book and tape rows outlive the final OHLCV bar, so seeking to bounds()'s
    high -- what "skip to end" would naively target -- was outside the chart range and 400'd.
    """
    day = _loaded_day(trd_ts=[5 * NS, 50 * NS], trd_px=[1.0, 1.0], trd_sz=[1, 1])
    assert day.bounds()[1] == 50 * NS
    assert Simulator._seekable_end_ns(day) == day.ohl_ts[-1]


def test_seekable_end_is_loadable_by_resolve_effective_ts() -> None:
    """Whatever the helper returns must survive the range check /api/snapshot applies."""
    day = _loaded_day(mbp_ts=[0, 99 * NS], bid_px=[[]] * 2, bid_sz=[[]] * 2, ask_px=[[]] * 2, ask_sz=[[]] * 2)
    end = Simulator._seekable_end_ns(day)
    effective, _warn = Simulator._resolve_effective_ts(day, end)
    assert effective == end


def test_seekable_end_is_the_last_bar_when_bars_outlast_the_tape() -> None:
    day = _loaded_day(trd_ts=[NS], trd_px=[1.0], trd_sz=[1])
    assert Simulator._seekable_end_ns(day) == 9 * NS


def test_seekable_end_is_none_without_bars() -> None:
    day = _loaded_day(ohl_ts=[], ohl_o=[], ohl_h=[], ohl_l=[], ohl_c=[], ohl_v=[])
    assert Simulator._seekable_end_ns(day) is None


# ---------------- partial-depth books (recorded sessions) ----------------
#
# A recorded session writes null for depth levels the venue never published, and IB routinely
# shows fewer than 10 on a thin small cap. pyarrow reads a nullable int column back as float64
# with NaN in the holes, and `int(nan)` raised, so /api/snapshot 500'd and a recorded day could
# not be opened at all.

NAN = float("nan")


@pytest.mark.parametrize(
    "value,expected",
    [
        (None, 0),
        (NAN, 0),
        (100, 100),
        (100.0, 100),
        (100.7, 100),
        ("nonsense", 0),
    ],
)
def test_size_to_int_treats_missing_levels_as_no_shares(value, expected) -> None:
    assert Simulator._size_to_int(value) == expected


def _partial_ladder():
    """Two real levels, eight never published."""
    px = [5.00, 4.99] + [NAN] * 8
    sz = [100, 200] + [NAN] * 8
    return px, sz


def test_a_book_with_unpublished_levels_does_not_crash_the_snapshot() -> None:
    bid_px, bid_sz = _partial_ladder()
    ask_px, ask_sz = _partial_ladder()
    day = _loaded_day(
        mbp_ts=[10 * NS],
        bid_px=[bid_px], bid_sz=[bid_sz],
        ask_px=[ask_px], ask_sz=[ask_sz],
    )

    ts, book = Simulator._book_at_or_before(day, 20 * NS)

    assert ts == 10 * NS
    assert book["bids"][0] == [5.00, 100]
    assert book["bids"][1] == [4.99, 200]
    # An absent level is reported the same way the empty-book branch reports one.
    assert book["bids"][2:] == [[None, 0]] * 8
    assert book["asks"][2:] == [[None, 0]] * 8


def test_metadata_exposes_the_seekable_end(client, monkeypatch) -> None:
    day = _loaded_day(trd_ts=[50 * NS], trd_px=[1.0], trd_sz=[1])
    monkeypatch.setattr(Simulator, "_load_day", lambda *a, **k: day)
    r = client.get("/api/metadata", params={"symbol": "AAA", "day": "2025-01-02"})
    assert r.status_code == 200
    body = r.json()
    assert body["end_ns"] == 50 * NS
    assert body["seekable_end_ns"] == 9 * NS


# ---------------- inlined config JSON ----------------

def test_inlined_config_cannot_break_out_of_the_script_element() -> None:
    payload = {"evil": "</script><img src=x onerror=alert(1)>"}
    encoded = Simulator._json_for_inline_script(payload)
    assert "</script>" not in encoded
    assert "<" not in encoded and ">" not in encoded
    # Still valid JSON, and still the same value once parsed.
    assert json.loads(encoded) == payload


def test_inlined_config_escapes_line_and_paragraph_separators() -> None:
    encoded = Simulator._json_for_inline_script({"k": "a\u2028b\u2029c"})
    assert "\u2028" not in encoded and "\u2029" not in encoded
    assert json.loads(encoded)["k"] == "a\u2028b\u2029c"


def test_none_config_serializes_to_null() -> None:
    assert Simulator._json_for_inline_script(None) == "null"


def test_index_page_contains_no_unsubstituted_placeholders(client) -> None:
    r = client.get("/")
    assert r.status_code == 200
    for placeholder in ("__DISK_LAYOUT__", "__DISK_HOTKEYS__", "__DISK_COMMANDS__", "__DISK_SETTINGS__"):
        assert placeholder not in r.text


# ---------------- config writes ----------------

def test_unknown_config_name_is_refused(client) -> None:
    r = client.post("/api/config/save", json={"name": "../../evil", "data": {}})
    assert r.status_code == 400


def test_non_object_config_is_refused(client) -> None:
    r = client.post("/api/config/save", json={"name": "layout", "data": [1, 2, 3]})
    assert r.status_code == 400
    assert "object" in r.json()["detail"]


def test_oversized_config_is_refused(client) -> None:
    r = client.post("/api/config/save", json={"name": "layout", "data": {"x": "y" * 2_000_000}})
    assert r.status_code == 400
    assert "too large" in r.json()["detail"]


def test_cross_origin_config_write_is_refused(client) -> None:
    r = client.post(
        "/api/config/save",
        json={"name": "layout", "data": {}},
        headers={"Origin": "http://evil.example"},
    )
    assert r.status_code == 403


def test_save_as_rejects_a_traversing_filename(client) -> None:
    r = client.post(
        "/api/config/save_as",
        json={"kind": "layout", "filename": "../../../evil.json", "data": {}},
    )
    assert r.status_code == 400


def test_atomic_json_write_leaves_no_temp_file(tmp_path: Path) -> None:
    target = tmp_path / "cfg.json"
    Simulator._write_json_atomic(target, {"a": 1})
    assert json.loads(target.read_text()) == {"a": 1}
    assert not list(tmp_path.glob("*.tmp"))


def test_atomic_json_write_preserves_the_old_file_when_serialization_fails(tmp_path: Path) -> None:
    target = tmp_path / "cfg.json"
    Simulator._write_json_atomic(target, {"good": True})

    class Unserializable:
        pass

    with pytest.raises(TypeError):
        Simulator._write_json_atomic(target, {"bad": Unserializable()})
    # The previously good config must survive a failed write.
    assert json.loads(target.read_text()) == {"good": True}
    assert not list(tmp_path.glob("*.tmp"))


# ---------------- bot trade reviews ----------------

def _write_bot_review_run(tmp_path: Path, *, schema_version: int = 2) -> Path:
    root = tmp_path / "botruns"
    run_dir = root / "review-run"
    run_dir.mkdir(parents=True)
    day, symbol = "2025-01-02", "AAA"
    (run_dir / "index.json").write_text(
        json.dumps(
            {
                "run_id": "review-run",
                "schema_version": schema_version,
                "sessions": [{"day": day, "symbol": symbol, "trades": 1}],
            }
        )
    )
    (run_dir / f"{day}.{symbol}.json").write_text(
        json.dumps(
            {
                "run_id": "review-run",
                "day": day,
                "symbol": symbol,
                "trades": [
                    {
                        "candidate_id": "c-trade",
                        "entry_ts_ns": 200_000_000_000,
                        "held_seconds": 5.5,
                        "pnl": 42.0,
                        "realized_r": 1.2,
                        "reason": "target_2",
                    }
                ],
                "fills": [],
                "candidates": [
                    {
                        "candidate_id": "c-trade",
                        "ts_ns": 200_000_000_000,
                        "detector": "micropullback",
                        "outcome": "emitted",
                        "blocking_factors": [],
                    },
                    {
                        "candidate_id": "c-one",
                        "ts_ns": 300_000_000_000,
                        "detector": "level_break",
                        "outcome": "rejected",
                        "failed_gates": ["green_light"],
                        "blocking_factors": ["green_light"],
                    },
                    {
                        "candidate_id": "c-two",
                        "ts_ns": 400_000_000_000,
                        "detector": "hod_break",
                        "outcome": "emitted",
                        "failed_gates": [],
                        "blocking_factors": ["regime_gate", "max_open_positions"],
                    },
                    {
                        "candidate_id": "c-three",
                        "ts_ns": 500_000_000_000,
                        "detector": "new_high",
                        "outcome": "rejected",
                        "failed_gates": ["a", "b", "c"],
                        "blocking_factors": ["a", "b", "c"],
                    },
                ],
            }
        )
    )
    return root


def test_bot_reviews_lists_trades_and_one_or_two_factor_near_misses(
    client, monkeypatch, tmp_path: Path
) -> None:
    root = _write_bot_review_run(tmp_path)
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: root)

    r = client.get("/api/botreviews", params={"run": "review-run"})

    assert r.status_code == 200
    body = r.json()
    assert body["complete_blocking_factors"] is True
    assert [(x["candidate_id"], x["item_type"]) for x in body["items"]] == [
        ("c-trade", "trade"),
        ("c-one", "near_miss"),
        ("c-two", "near_miss"),
    ]
    trade = body["items"][0]
    assert trade["before_ts_ns"] == 140_000_000_000
    assert trade["after_ts_ns"] == 265_500_000_000


def test_bot_reviews_old_exports_fall_back_to_failed_gates(
    client, monkeypatch, tmp_path: Path
) -> None:
    root = _write_bot_review_run(tmp_path, schema_version=1)
    session_path = root / "review-run" / "2025-01-02.AAA.json"
    session = json.loads(session_path.read_text())
    for candidate in session["candidates"]:
        candidate.pop("blocking_factors", None)
    session_path.write_text(json.dumps(session))
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: root)

    r = client.get("/api/botreviews", params={"run": "review-run"})

    assert r.status_code == 200
    assert r.json()["complete_blocking_factors"] is False
    ids = [x["candidate_id"] for x in r.json()["items"]]
    assert ids == ["c-trade", "c-one"]


def test_bot_review_save_upserts_one_atomic_jsonl_row(
    client, monkeypatch, tmp_path: Path
) -> None:
    root = _write_bot_review_run(tmp_path)
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: root)

    for note in ("First thought", "Updated thought"):
        r = client.post(
            "/api/botreviews",
            json={"run": "review-run", "candidate_id": "c-trade", "note": note},
        )
        assert r.status_code == 200

    path = root / "review-run" / "reviews.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(rows) == 1
    assert rows[0]["candidate_id"] == "c-trade"
    assert rows[0]["note"] == "Updated thought"
    assert not (root / "review-run" / "reviews.jsonl.tmp").exists()
    read_back = client.get("/api/botreviews", params={"run": "review-run"}).json()
    assert read_back["items"][0]["review"]["note"] == "Updated thought"


def test_bot_review_write_validates_origin_and_membership(
    client, monkeypatch, tmp_path: Path
) -> None:
    root = _write_bot_review_run(tmp_path)
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: root)
    payload = {"run": "review-run", "candidate_id": "c-trade", "note": "x"}

    cross_origin = client.post(
        "/api/botreviews", json=payload, headers={"Origin": "http://evil.example"}
    )
    missing = client.post(
        "/api/botreviews",
        json={**payload, "candidate_id": "c-does-not-exist"},
    )

    assert cross_origin.status_code == 403
    assert missing.status_code == 404


def test_bot_review_write_rejects_traversal_and_oversized_notes(
    client, monkeypatch, tmp_path: Path
) -> None:
    root = _write_bot_review_run(tmp_path)
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: root)

    traversal = client.post(
        "/api/botreviews",
        json={"run": "../../etc", "candidate_id": "c-trade", "note": "x"},
    )
    oversized = client.post(
        "/api/botreviews",
        json={"run": "review-run", "candidate_id": "c-trade", "note": "x" * 100_001},
    )

    assert traversal.status_code == 400
    assert oversized.status_code == 400


# ---------------- caches are bounded ----------------

def test_caches_are_bounded_lrus() -> None:
    from collections import OrderedDict

    for cache, cap in (
        (Simulator._BOOKTAPE_CACHE, Simulator._BOOKTAPE_CACHE_MAX),
        (Simulator._OHLCV_CACHE, Simulator._OHLCV_CACHE_MAX),
        (Simulator._CACHE, Simulator._DAY_CACHE_MAX),
        (Simulator._NEWS_CACHE, Simulator._NEWS_CACHE_MAX),
    ):
        assert isinstance(cache, OrderedDict)
        assert cap > 0


def test_cache_evicts_the_least_recently_used_entry() -> None:
    from collections import OrderedDict

    cache: OrderedDict = OrderedDict()
    for i in range(5):
        Simulator._cache_put(cache, f"k{i}", i, max_items=3)
    assert list(cache.keys()) == ["k2", "k3", "k4"]

    # Touching an entry protects it from the next eviction.
    Simulator._cache_get(cache, "k2")
    Simulator._cache_put(cache, "k5", 5, max_items=3)
    assert "k2" in cache
    assert "k3" not in cache


def test_load_once_computes_a_value_a_single_time() -> None:
    from collections import OrderedDict

    cache: OrderedDict = OrderedDict()
    calls = []

    def loader():
        calls.append(1)
        return "value"

    for _ in range(5):
        assert Simulator._load_once(cache, "k", 4, loader) == "value"
    assert len(calls) == 1, "the loader must run once even across repeated calls"


def test_load_once_is_thread_safe_under_concurrent_first_calls() -> None:
    """The stampede this prevents: several requests each starting the same multi-second read."""
    import threading
    import time
    from collections import OrderedDict

    cache: OrderedDict = OrderedDict()
    calls = []

    def loader():
        calls.append(1)
        time.sleep(0.05)  # simulate a slow parquet read
        return "value"

    results = []
    threads = [
        threading.Thread(target=lambda: results.append(Simulator._load_once(cache, "k", 4, loader)))
        for _ in range(8)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert results == ["value"] * 8
    assert len(calls) == 1, f"expected a single load, got {len(calls)}"
