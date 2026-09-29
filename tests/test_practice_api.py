"""
Practice-session journal and statistics.

A practice session is one sitting: fills/loads/tags stream into an append-only JSONL journal and
ending the session computes combined stats (win rate, profit factor, discipline metrics, per-tag
and per-symbol breakdowns) across every ticker traded. These tests exercise the real FastAPI
endpoints plus the pure pairing/statistics helpers.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Simulator"))

fastapi_testclient = pytest.importorskip("fastapi.testclient")
Simulator = pytest.importorskip("Simulator")

NS = 1_000_000_000


@pytest.fixture()
def client(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(Simulator, "_practice_root", lambda: tmp_path / "practicesessions")
    monkeypatch.setattr(Simulator, "_botruns_root", lambda: tmp_path / "botruns")
    # The blind alias cache is process-global; empty it so aliases from other tests cannot leak in.
    monkeypatch.setattr(Simulator, "_BLIND_SESSIONS", {})
    return fastapi_testclient.TestClient(Simulator.APP)


def _fill(ts_s: float, sym: str, side: str, qty: int, px: float, fee: float = 0.0) -> dict:
    return {
        "type": "fill", "ts_ns": int(ts_s * NS), "symbol": sym,
        "side": side, "qty": qty, "price": px, "fee": fee,
    }


def _start(client) -> str:
    r = client.post("/api/practice/start", json={"title": "test sitting"})
    assert r.status_code == 200
    body = r.json()
    assert body["session_id"].startswith("ps-")
    assert body["ended_at"] is None
    return body["session_id"]


def _post_events(client, sid: str, events: list) -> None:
    r = client.post("/api/practice/event", json={"session": sid, "events": events})
    assert r.status_code == 200, r.text
    assert r.json()["appended"] == len(events)


# ---------------- full session flow ----------------

def test_full_session_flow_computes_combined_stats(client) -> None:
    sid = _start(client)
    _post_events(client, sid, [
        {"type": "load", "symbol": "AAA", "day": "2025-01-02", "blind": False},
        _fill(100, "AAA", "BUY", 100, 1.00, fee=0.06),
        {"type": "tag", "ts_ns": 120 * NS, "symbol": "AAA", "tag": "micro-pb"},
        _fill(160, "AAA", "SELL", 100, 1.10, fee=0.10),   # +10.00 gross, 0.16 fees
        _fill(300, "AAA", "BUY", 100, 2.00, fee=0.06),
        _fill(400, "AAA", "SELL", 100, 1.90, fee=0.10),   # -10.00 gross, 0.16 fees
    ])

    r = client.post("/api/practice/end", json={"session": sid})
    assert r.status_code == 200, r.text
    s = r.json()

    t = s["totals"]
    assert t["trades"] == 2 and t["closed"] == 2
    assert t["wins"] == 1 and t["losses"] == 1 and t["scratches"] == 0
    assert t["win_rate"] == 0.5
    assert t["net"] == pytest.approx(-0.32)
    assert t["fees"] == pytest.approx(0.32)
    assert t["fills"] == 4
    assert t["open_at_end"] == 0

    assert s["equity_curve"] == [9.84, -0.32]
    assert s["per_symbol"]["AAA"]["trades"] == 2
    assert s["per_tag"]["micro-pb"]["trades"] == 1
    assert s["per_tag"]["micro-pb"]["net"] == pytest.approx(9.84)
    assert s["session_days"] == [
        {"symbol": "AAA", "day": "2025-01-02", "alias": None, "net": -0.32, "trades": 2}
    ]
    assert s["blind_reveals"] == []
    assert s["meta"]["ended_at"]

    # It shows up in the session list with its headline numbers.
    listed = client.get("/api/practice/sessions").json()["sessions"]
    assert [x["session_id"] for x in listed] == [sid]
    assert listed[0]["net"] == pytest.approx(-0.32)

    # And the detail endpoint serves the persisted summary.
    detail = client.get("/api/practice/session", params={"id": sid}).json()
    assert detail["summary"]["totals"]["net"] == pytest.approx(-0.32)


def test_live_stats_are_available_before_the_session_ends(client) -> None:
    sid = _start(client)
    _post_events(client, sid, [
        _fill(10, "BBB", "BUY", 50, 2.00),
        _fill(20, "BBB", "SELL", 50, 2.20),
    ])
    detail = client.get("/api/practice/session", params={"id": sid}).json()
    assert detail["meta"]["ended_at"] is None
    assert detail["summary"]["totals"]["net"] == pytest.approx(10.0)


def test_an_unclosed_position_is_flagged_not_hidden(client) -> None:
    sid = _start(client)
    _post_events(client, sid, [_fill(10, "CCC", "BUY", 100, 3.00)])
    s = client.post("/api/practice/end", json={"session": sid}).json()
    assert s["totals"]["trades"] == 1
    assert s["totals"]["closed"] == 0
    assert s["totals"]["open_at_end"] == 1
    assert s["equity_curve"] == []


# ---------------- validation ----------------

def test_event_posts_are_validated(client) -> None:
    assert client.post("/api/practice/event", json={"session": "nope", "events": [{}]}).status_code == 400
    assert client.post(
        "/api/practice/event",
        json={"session": "ps-20250101-000000-abcd", "events": [{"type": "fill"}]},
    ).status_code == 404

    sid = _start(client)
    assert client.post("/api/practice/event", json={"session": sid, "events": []}).status_code == 400
    assert client.post("/api/practice/event", json={"session": sid, "events": [{"no_type": 1}]}).status_code == 400
    too_many = [{"type": "note"}] * (Simulator._PRACTICE_EVENTS_PER_POST + 1)
    assert client.post("/api/practice/event", json={"session": sid, "events": too_many}).status_code == 400


# ---------------- round-trip pairing (pure helper) ----------------

def test_round_trips_handle_a_flip_through_zero() -> None:
    fills = [
        _fill(10, "AAA", "BUY", 100, 1.00),
        _fill(20, "AAA", "SELL", 200, 1.10),  # closes the long AND opens a 100-share short
        _fill(30, "AAA", "BUY", 100, 1.05),   # covers
    ]
    trades = Simulator._practice_round_trips(fills)
    assert len(trades) == 2
    long_t, short_t = trades
    assert long_t["direction"] == "long"
    assert long_t["gross"] == pytest.approx(10.0)
    assert long_t["exit_ts_ns"] == 20 * NS
    assert short_t["direction"] == "short"
    assert short_t["gross"] == pytest.approx(5.0)  # 1.10 -> 1.05 on 100 shares
    assert short_t["exit_ts_ns"] == 30 * NS


def test_scaling_in_uses_weighted_average_cost() -> None:
    fills = [
        _fill(10, "AAA", "BUY", 100, 1.00),
        _fill(20, "AAA", "BUY", 100, 2.00),   # avg cost 1.50
        _fill(30, "AAA", "SELL", 200, 1.75),  # +0.25 * 200
    ]
    trades = Simulator._practice_round_trips(fills)
    assert len(trades) == 1
    assert trades[0]["gross"] == pytest.approx(50.0)
    assert trades[0]["max_shares"] == 200


# ---------------- discipline metrics ----------------

def test_revenge_trade_is_a_quick_reentry_after_a_losing_exit() -> None:
    fills = [
        _fill(100, "AAA", "BUY", 100, 2.00),
        _fill(150, "AAA", "SELL", 100, 1.90),   # loss, exit at t=150
        _fill(200, "AAA", "BUY", 100, 1.95),    # 50s later: revenge
        _fill(260, "AAA", "SELL", 100, 2.05),
    ]
    trades = Simulator._practice_round_trips(fills)
    d = Simulator._discipline_stats(trades)
    assert d["revenge_trades"] == 1
    assert d["max_consecutive_losses"] == 1
    assert d["avg_hold_win_s"] == pytest.approx(60.0)
    assert d["avg_hold_loss_s"] == pytest.approx(50.0)


def test_reentry_long_after_a_loss_is_not_revenge() -> None:
    fills = [
        _fill(100, "AAA", "BUY", 100, 2.00),
        _fill(150, "AAA", "SELL", 100, 1.90),
        _fill(150 + 600, "AAA", "BUY", 100, 1.95),  # 10 minutes later
        _fill(150 + 700, "AAA", "SELL", 100, 2.05),
    ]
    d = Simulator._discipline_stats(Simulator._practice_round_trips(fills))
    assert d["revenge_trades"] == 0


# ---------------- blind days inside a practice session ----------------

def test_coach_compares_entries_with_bot_candidates(client) -> None:
    import json as _json

    root = Simulator._botruns_root()
    d = root / "run-a"
    d.mkdir(parents=True, exist_ok=True)
    (d / "index.json").write_text(_json.dumps({
        "run_id": "run-a", "exported_at": "2026-01-01T00:00:00",
        "sessions": [{"day": "2025-01-02", "symbol": "AAA"}],
    }))
    (d / "2025-01-02.AAA.json").write_text(_json.dumps({
        "trades": [], "fills": [],
        "candidates": [
            {"candidate_id": "c1", "ts_ns": 100 * NS, "outcome": "emitted"},
            {"candidate_id": "c2", "ts_ns": 1000 * NS, "outcome": "emitted"},
        ],
    }))

    sid = _start(client)
    _post_events(client, sid, [
        {"type": "load", "symbol": "AAA", "day": "2025-01-02", "blind": False},
        _fill(130, "AAA", "BUY", 100, 1.00),    # 30s after candidate c1: taken
        _fill(200, "AAA", "SELL", 100, 1.10),
        _fill(500, "AAA", "BUY", 100, 1.20),    # matches nothing: off-script
        _fill(560, "AAA", "SELL", 100, 1.10),
    ])
    s = client.post("/api/practice/end", json={"session": sid}).json()

    assert s["coach"] == [{
        "symbol": "AAA", "day": "2025-01-02", "alias": None, "run_id": "run-a",
        "setups_detected": 2, "setups_taken": 1, "setups_missed": 1,
        "off_script_entries": 1, "avg_entry_delay_s": 30.0,
    }]


def test_blind_days_are_revealed_in_the_summary(client) -> None:
    sess = Simulator._make_blind_session("BBB", "2026-01-05", start_ts_ns=1_767_621_600 * NS, jitter_s=0)
    alias = sess["alias"]

    sid = _start(client)
    _post_events(client, sid, [
        {"type": "load", "symbol": alias, "day": sess["fake_day"], "blind": True},
        _fill(100, alias, "BUY", 100, 5.00),
        _fill(160, alias, "SELL", 100, 5.50),
    ])
    s = client.post("/api/practice/end", json={"session": sid}).json()

    assert s["blind_reveals"] == [{"alias": alias, "symbol": "BBB", "day": "2026-01-05"}]
    # Session-day stats carry the REAL identity, so the worst-day sampler can weight it later.
    assert s["session_days"] == [
        {"symbol": "BBB", "day": "2026-01-05", "alias": alias, "net": 50.0, "trades": 1}
    ]
    # Ending the session marks the alias revealed.
    assert Simulator._blind_lookup(alias)["revealed"] is True
