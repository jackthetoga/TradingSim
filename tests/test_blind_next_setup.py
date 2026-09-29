"""
Blind sessions (anonymized practice days) and the next-setup jump.

Blind mode's contract: the client receives an alias symbol, a fake (week-shifted) calendar day and
a shifted clock, and NOTHING in any response identifies the real ticker or date. Time-of-day and
weekday must survive the shift exactly, because intraday setups depend on them.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Simulator"))

fastapi_testclient = pytest.importorskip("fastapi.testclient")
Simulator = pytest.importorskip("Simulator")
DataCatalog = pytest.importorskip("DataCatalog")

NS = 1_000_000_000
ET = ZoneInfo("America/New_York")


@pytest.fixture()
def client(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(Simulator, "_practice_root", lambda: tmp_path / "practicesessions")
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: tmp_path / "botruns")
    monkeypatch.setattr(Simulator, "_BLIND_SESSIONS", {})
    return fastapi_testclient.TestClient(Simulator.APP)


# ---------------- the clock shift ----------------

@pytest.mark.parametrize("real_day", ["2026-01-05", "2026-07-29", "2025-11-13"])
def test_shift_preserves_weekday_and_wall_clock(real_day: str) -> None:
    weeks = Simulator._pick_blind_shift_weeks(real_day)
    real = datetime.strptime(real_day, "%Y-%m-%d")
    fake = real - __import__("datetime").timedelta(weeks=weeks)
    assert fake.weekday() == real.weekday()
    # Same UTC offset at noon on both dates => identical ET wall-clock times after the shift.
    assert real.replace(hour=12, tzinfo=ET).utcoffset() == fake.replace(hour=12, tzinfo=ET).utcoffset()


def test_shift_payload_moves_every_known_ts_key_and_nothing_else() -> None:
    shift = 7 * 86400 * NS
    payload = {
        "ts_effective": 100 * NS,
        "price": 42.5,
        "candles": [{"t": 50 * NS, "o": 1.0, "v": 900}],
        "trades": [{"ts_event": 60 * NS, "size": 10}],
        "book_ts": None,
        "warning": "untouched",
    }
    out = Simulator._shift_payload(payload, shift)
    assert out["ts_effective"] == 100 * NS - shift
    assert out["candles"][0]["t"] == 50 * NS - shift
    assert out["candles"][0]["v"] == 900          # not a timestamp key
    assert out["trades"][0]["ts_event"] == 60 * NS - shift
    assert out["price"] == 42.5
    assert out["book_ts"] is None
    assert out["warning"] == "untouched"
    assert Simulator._shift_payload(payload, 0) is payload


# ---------------- alias lifecycle ----------------

def test_make_and_resolve_a_blind_session(client) -> None:
    start_real = int(datetime(2026, 1, 5, 7, 0, tzinfo=ET).timestamp()) * NS
    sess = Simulator._make_blind_session("MNTS", "2026-01-05", start_real, jitter_s=0)
    alias = sess["alias"]
    assert alias.startswith("SIM-") and len(alias) == 8
    assert sess["start_ts_ns_real"] == start_real  # jitter disabled

    real_sym, real_day, shift = Simulator._resolve_replay_target(alias, sess["fake_day"])
    assert (real_sym, real_day, shift) == ("MNTS", "2026-01-05", sess["shift_ns"])

    # The fake start renders as the SAME wall-clock time on the fake day.
    fake_start = (start_real - shift) / NS
    assert datetime.fromtimestamp(fake_start, tz=ET).strftime("%H:%M:%S") == "07:00:00"
    assert datetime.fromtimestamp(fake_start, tz=ET).strftime("%Y-%m-%d") == sess["fake_day"]

    # Non-aliases pass straight through; unknown aliases are refused.
    assert Simulator._resolve_replay_target("AAPL", "2025-01-02") == ("AAPL", "2025-01-02", 0)
    with pytest.raises(Exception) as exc:
        Simulator._resolve_replay_target("SIM-ZZZZ", "2025-01-02")
    assert getattr(exc.value, "status_code", None) == 404


def test_blind_lookup_survives_a_server_restart(client) -> None:
    sess = Simulator._make_blind_session("CCC", "2026-01-05", 1_767_621_600 * NS)
    Simulator._BLIND_SESSIONS.clear()  # simulate a fresh process; the on-disk copy remains
    found = Simulator._blind_lookup(sess["alias"])
    assert found is not None and found["symbol"] == "CCC"


def test_data_endpoints_refuse_an_unknown_alias(client) -> None:
    r = client.get("/api/metadata", params={"symbol": "SIM-ZZZZ", "day": "2025-01-02"})
    assert r.status_code == 404
    assert "unknown blind session" in r.json()["detail"]


def test_news_is_suppressed_for_blind_sessions(client) -> None:
    sess = Simulator._make_blind_session("DDD", "2026-01-05", 1_767_621_600 * NS)
    r = client.get("/api/news", params={"symbol": sess["alias"], "day": sess["fake_day"]})
    assert r.status_code == 200
    body = r.json()
    assert body["blind"] is True and body["items"] == []
    assert "DDD" not in r.text and "2026-01-05" not in r.text


# ---------------- /api/blind/start ----------------

def test_blind_start_response_contains_no_identifying_detail(client, monkeypatch) -> None:
    start_real = int(datetime(2026, 1, 5, 7, 0, tzinfo=ET).timestamp()) * NS
    item = DataCatalog.CatalogItem(
        symbol="SECRETX", day="2026-01-05", start_ts_ns=start_real,
        start_et="2026-01-05 07:00:00", label="SECRETX 2026-01-05 7:00",
    )
    monkeypatch.setattr(DataCatalog, "scan_catalog", lambda *a, **k: [item])

    r = client.post("/api/blind/start", json={"jitter_s": 0})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["alias"].startswith("SIM-")
    assert body["day"] != "2026-01-05"
    assert "SECRETX" not in r.text and "2026-01-05" not in r.text
    # Blind clock start == real start minus the shift, still 07:00 ET on the fake day.
    assert datetime.fromtimestamp(body["start_ts_ns"] / NS, tz=ET).strftime("%H:%M:%S") == "07:00:00"
    assert body["ts"].startswith(body["day"])

    reveal = client.post("/api/blind/reveal", json={"alias": body["alias"]})
    assert reveal.status_code == 200
    assert reveal.json() == {"alias": body["alias"], "symbol": "SECRETX", "day": "2026-01-05"}


def test_blind_sampler_weights_losing_days_heaviest(client, monkeypatch) -> None:
    items = [
        DataCatalog.CatalogItem("LOSER", "2026-01-05", 0, "", ""),
        DataCatalog.CatalogItem("WINNER", "2026-01-06", 0, "", ""),
        DataCatalog.CatalogItem("FRESH", "2026-01-07", 0, "", ""),
    ]
    monkeypatch.setattr(
        Simulator, "_practice_day_results",
        lambda: {("LOSER", "2026-01-05"): -50.0, ("WINNER", "2026-01-06"): 80.0},
    )
    assert Simulator._blind_sample_weights(items) == [3.0, 1.0, 2.0]


# ---------------- /api/next_setup ----------------

def _write_run(root: Path, run_id: str, exported_at: str, day: str, symbol: str, candidates: list) -> None:
    d = root / run_id
    d.mkdir(parents=True, exist_ok=True)
    (d / "index.json").write_text(json.dumps({
        "run_id": run_id, "exported_at": exported_at, "schema_version": 2,
        "sessions": [{"day": day, "symbol": symbol}],
    }))
    (d / f"{day}.{symbol}.json").write_text(json.dumps({
        "run_id": run_id, "day": day, "symbol": symbol,
        "trades": [], "fills": [], "candidates": candidates,
    }))


CANDS = [
    {"candidate_id": "c1", "ts_ns": 100 * NS, "detector": "micropullback", "outcome": "emitted", "grade": "A"},
    {"candidate_id": "c2", "ts_ns": 200 * NS, "detector": "new_high_1m", "outcome": "rejected"},
    {"candidate_id": "c3", "ts_ns": 300 * NS, "detector": "new_high_1m", "outcome": "emitted", "grade": "B"},
]


def test_next_setup_returns_the_first_candidate_after_the_playhead(client, tmp_path: Path) -> None:
    _write_run(Simulator._botruns_root(), "run-a", "2026-01-01T00:00:00", "2026-01-05", "MNTS", CANDS)

    r = client.get("/api/next_setup", params={"symbol": "MNTS", "day": "2026-01-05", "after_ts_ns": 50 * NS})
    body = r.json()
    assert body["found"] and body["ts_ns"] == 100 * NS
    assert body["detector"] == "micropullback" and body["remaining"] == 2

    # Rejected candidates are skipped unless scope=all.
    r = client.get("/api/next_setup", params={"symbol": "MNTS", "day": "2026-01-05", "after_ts_ns": 150 * NS})
    assert r.json()["ts_ns"] == 300 * NS
    r = client.get("/api/next_setup", params={
        "symbol": "MNTS", "day": "2026-01-05", "after_ts_ns": 150 * NS, "scope": "all",
    })
    assert r.json()["ts_ns"] == 200 * NS

    # Nothing left.
    r = client.get("/api/next_setup", params={"symbol": "MNTS", "day": "2026-01-05", "after_ts_ns": 350 * NS})
    assert r.json()["found"] is False


def test_next_setup_reports_when_no_run_covers_the_session(client) -> None:
    r = client.get("/api/next_setup", params={"symbol": "XYZ", "day": "2025-01-02", "after_ts_ns": 0})
    body = r.json()
    assert body["found"] is False
    assert "no bot run covers" in (body["detail"] or "")


def test_next_setup_falls_back_to_an_older_run_with_candidates_left(client) -> None:
    root = Simulator._botruns_root()
    _write_run(root, "run-old", "2026-01-01T00:00:00", "2026-01-05", "MNTS", CANDS)
    exhausted = [{"candidate_id": "c0", "ts_ns": 10 * NS, "detector": "micropullback", "outcome": "emitted"}]
    _write_run(root, "run-new", "2026-02-01T00:00:00", "2026-01-05", "MNTS", exhausted)

    r = client.get("/api/next_setup", params={"symbol": "MNTS", "day": "2026-01-05", "after_ts_ns": 50 * NS})
    body = r.json()
    assert body["found"] and body["run_id"] == "run-old" and body["ts_ns"] == 100 * NS


def test_next_setup_speaks_the_blind_clock_for_aliases(client) -> None:
    _write_run(Simulator._botruns_root(), "run-a", "2026-01-01T00:00:00", "2026-01-05", "MNTS", CANDS)
    sess = Simulator._make_blind_session("MNTS", "2026-01-05", 1_767_621_600 * NS, jitter_s=0)
    shift = sess["shift_ns"]

    r = client.get("/api/next_setup", params={
        "symbol": sess["alias"], "day": sess["fake_day"], "after_ts_ns": 50 * NS - shift,
    })
    body = r.json()
    assert body["found"] is True
    assert body["ts_ns"] == 100 * NS - shift
    assert "MNTS" not in r.text and "2026-01-05" not in r.text


# ---------------- end-to-end against real market data (skipped if none on disk) ----------------

def _first_real_session(client):
    r = client.get("/api/catalog")
    if r.status_code != 200:
        return None
    items = r.json().get("items") or []
    return items[0] if items else None


def test_blind_snapshot_is_the_real_snapshot_on_a_shifted_clock(client) -> None:
    """The strongest blind guarantee: byte-identical market data, only the clock moved."""
    item = _first_real_session(client)
    if not item:
        pytest.skip("no replayable market data in databento_out")
    sess = Simulator._make_blind_session(item["symbol"], item["day"], item["start_ts_ns"], jitter_s=0)
    shift = sess["shift_ns"]
    # A minute in, so the snapshot window contains real book/tape/candles.
    ts_real = int(item["start_ts_ns"]) + 60 * NS

    real = client.get("/api/snapshot", params={"symbol": item["symbol"], "day": item["day"], "ts_ns": ts_real})
    blind = client.get("/api/snapshot", params={
        "symbol": sess["alias"], "day": sess["fake_day"], "ts_ns": ts_real - shift,
    })
    assert real.status_code == 200 and blind.status_code == 200
    assert Simulator._shift_payload(real.json(), shift) == blind.json()
    # And nothing in the blind body names the real day.
    assert item["day"] not in blind.text
