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
