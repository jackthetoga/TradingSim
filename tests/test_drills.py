"""
Skill drills: the tape miner, the graders, the public (blind) view of a scenario, and the
/api/drills endpoints.

Graders are exercised on hand-built tapes and scenarios so each rule ("flat within N seconds of
the bailout deadline", "never add down") is pinned to an exact number rather than to whatever a
real session happened to contain.
"""

from __future__ import annotations

import json
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Simulator"))

np = pytest.importorskip("numpy")
import Drills  # noqa: E402

NS = Drills.NS
T0 = 29_000_000 * 60 * NS  # minute-aligned


# ---------------- synthetic sessions ----------------

def _session_points():
    """Flat open, a 5-minute leg to 5.50, a two-bar pullback, then the first candle to make a new high."""
    pts = []
    for m in range(26):
        for s in range(60):
            if m < 10:
                p = 5.00 + 0.01 * (s % 2)
            elif m < 15:
                p = 5.00 + 0.10 * (m - 10) + 0.10 * (s / 59)
            elif m == 15:
                p = 5.49 - 0.09 * (s / 59)
            elif m == 16:
                p = 5.41 - 0.05 * (s / 59)
            elif m == 17:
                p = 5.37 if s < 20 else 5.37 + 0.28 * ((s - 20) / 39)
            else:
                p = 5.65 + 0.15 * ((m - 18) * 60 + s) / 479
            pts.append((T0 + (m * 60 + s) * NS, round(p, 4)))
    return pts


def _mined():
    pts = _session_points()
    return Drills.mine_tape([t for t, _ in pts], [p for _, p in pts], [2000] * len(pts))


def _tape(points):
    """Tape from (seconds after T0, price) points, one print each."""
    return Drills.make_tape(
        [T0 + int(s * NS) for s, _ in points], [p for _, p in points], [1000] * len(points)
    )


def _fill(sec, side, qty, px, fee=0.0):
    return {"ts_ns": T0 + int(sec * NS), "side": side, "qty": qty, "price": px, "fee": fee}


def _trade_sc(skill, **hidden):
    trig = {
        "ts_ns": T0 + 100 * NS, "arm_ns": T0 + 60 * NS, "trigger_px": 5.00, "level": 4.99,
        "stop_px": 4.90, "risk": 0.10, "flags": [], "feat": {}, "out": {
            "max_up": [0] * len(Drills.HORIZONS_S), "max_dn": [0] * len(Drills.HORIZONS_S),
            "stop_s": None, "t1r_s": None, "t2r_s": None, "t4r_s": None, "be_after_2r_s": None,
        },
    }
    sc = Drills._scenario(
        skill, "SYN", "2026-01-02", T0, T0 + 400 * NS, Drills.clean_params({}),
        task="t", rules=[], hidden={"trigger": trig, **hidden},
    )
    return sc


# ---------------- miner ----------------

def test_miner_finds_the_first_candle_to_make_a_new_high() -> None:
    m = _mined()
    assert m["version"] == Drills.MINER_VERSION
    json.dumps(m)  # banked on disk as JSON
    assert len(m["triggers"]) == 1
    t = m["triggers"][0]
    assert t["arm_ns"] == T0 + 17 * 60 * NS          # the breakout bar
    assert t["level"] == pytest.approx(5.41)         # high of the last pullback bar
    assert t["trigger_px"] == pytest.approx(5.42)
    assert t["stop_px"] == pytest.approx(5.37)       # low of the current candle
    assert T0 + 17 * 60 * NS < t["ts_ns"] < T0 + 18 * 60 * NS
    assert t["flags"] == []                          # a clean first pullback off a fresh high
    assert t["out"]["t2r_s"] is not None and t["out"]["stop_s"] is None


def test_miner_drops_bad_prints_and_sorts() -> None:
    tape = Drills.make_tape([3, 1, 2, 4], [1.0, float("nan"), 1.2, 0.0], [10, 10, 0, 10])
    assert list(tape.ts) == [3]


# ---------------- round trips ----------------

def test_trips_pair_longs_and_flag_adding_down_and_shorts() -> None:
    trips, shorts = Drills.trips_from_fills([
        _fill(10, "BUY", 500, 5.00, fee=0.5),
        _fill(20, "BUY", 500, 4.90),           # adding below cost
        _fill(30, "SELL", 1000, 4.80, fee=0.5),
        _fill(40, "SELL", 100, 4.80),          # flat: this would open a short
        _fill(50, "BUY", 100, 5.00),
    ])
    assert shorts == 1
    assert len(trips) == 2
    a = trips[0]
    assert a["max_shares"] == 1000 and a["exit_ts"] == T0 + 30 * NS
    assert len(a["adds_down"]) == 1
    assert a["net"] == pytest.approx(-150.0 - 1.0)
    assert trips[1]["exit_ts"] is None


# ---------------- graders ----------------

STALL = [(s, 5.00 if s % 2 else 5.01) for s in range(90, 131)] + [(s, 4.85) for s in range(131, 200)]


@pytest.mark.parametrize(
    "exit_s, exit_px, expect",
    [
        (111, 5.00, 100),   # flat within the 10s window + 3s grace
        (118, 5.00, 70),    # 7.5s late
        (140, 4.85, 30),    # late AND rode it into the stop
        (None, None, 0),    # never got out
    ],
)
def test_bailout_grades_how_fast_a_stalled_breakout_is_cut(exit_s, exit_px, expect) -> None:
    sc = _trade_sc("bailout")
    fills = [_fill(100.5, "BUY", 500, 5.00)]
    if exit_s is not None:
        fills.append(_fill(exit_s, "SELL", 500, exit_px))
    r = Drills.grade(sc, fills, [], {}, _tape(STALL))
    assert r["score"] == expect, r["items"]


def test_bailout_lets_a_working_breakout_run() -> None:
    tape = _tape([(s, 5.00 + 0.02 * (s - 100)) for s in range(100, 130)])
    r = Drills.grade(_trade_sc("bailout"), [_fill(100.5, "BUY", 500, 5.00)], [], {}, tape)
    assert r["score"] == 100
    early = Drills.grade(
        _trade_sc("bailout"), [_fill(100.5, "BUY", 500, 5.00), _fill(102, "SELL", 500, 5.01)], [], {}, tape
    )
    assert early["score"] == 75  # bailed before it had its 10 seconds
    on_time = Drills.grade(
        _trade_sc("bailout"), [_fill(100.5, "BUY", 500, 5.00), _fill(110, "SELL", 500, 5.01)], [], {}, tape
    )
    assert on_time["score"] == 100


def test_bailout_measures_progress_from_the_average_fill_of_the_opening_order() -> None:
    # A 500-share market order walked the book 4.95 -> 5.05; the stalled tape never reached
    # 5.05 + 5c, even though it is 6c above the first (cheapest) piece.
    fills = [_fill(100.5, "BUY", 100, 4.95), _fill(100.5, "BUY", 400, 5.05), _fill(140, "SELL", 500, 4.85)]
    r = Drills.grade(_trade_sc("bailout"), fills, [], {}, _tape(STALL))
    assert r["score"] == 30, r["items"]


def test_bailout_without_an_entry_on_the_break_scores_zero() -> None:
    assert Drills.grade(_trade_sc("bailout"), [], [], {}, _tape(STALL))["score"] == 0
    early = Drills.grade(_trade_sc("bailout"), [_fill(70, "BUY", 500, 4.97)], [], {}, _tape(STALL))
    assert early["score"] == 0 and "30s before the break" in early["items"][0]["text"]


STOP_HIT = [(s, 5.00) for s in range(95, 120)] + [(120, 4.89)] + [(s, 4.85) for s in range(121, 200)]
PLAN = [{"ts_ns": T0 + 90 * NS, "stop": 4.90, "target": 5.20}]


def test_stop_honored_within_grace_is_full_marks() -> None:
    fills = [_fill(100, "BUY", 500, 5.00), _fill(121, "SELL", 500, 4.88)]
    r = Drills.grade(_trade_sc("stop"), fills, PLAN, {}, _tape(STOP_HIT))
    assert r["score"] == 100, r["items"]


def test_stop_penalties() -> None:
    sc, tape = _trade_sc("stop"), _tape(STOP_HIT)
    on_time = [_fill(100, "BUY", 500, 5.00), _fill(121, "SELL", 500, 4.88)]
    assert Drills.grade(sc, on_time, [], {}, tape)["score"] == 65                   # no stop declared
    moved = PLAN + [{"ts_ns": T0 + 110 * NS, "stop": 4.80}]
    assert Drills.grade(sc, on_time, moved, {}, tape)["score"] == 70                # moved it lower
    held = [_fill(100, "BUY", 500, 5.00), _fill(160, "SELL", 500, 4.85)]
    assert Drills.grade(sc, held, PLAN, {}, tape)["score"] == 15                    # 40s past the stop
    added = [_fill(100, "BUY", 500, 5.00), _fill(110, "BUY", 500, 4.95), _fill(121, "SELL", 1000, 4.88)]
    assert Drills.grade(sc, added, PLAN, {}, tape)["score"] <= 20                   # averaged down
    never = [_fill(100, "BUY", 500, 5.00)]
    assert Drills.grade(sc, never, PLAN, {}, tape)["score"] == 0


def test_resting_stop_order_counts_as_the_declared_stop() -> None:
    plans = [{"ts_ns": T0 + 99 * NS, "stop": 4.90, "source": "order"}]
    fills = [_fill(100, "BUY", 500, 5.00), _fill(120.5, "SELL", 500, 4.89)]
    assert Drills.grade(_trade_sc("stop"), fills, plans, {}, _tape(STOP_HIT))["score"] == 100


RUN = [(s, 5.00 + 0.01 * (s - 100)) for s in range(100, 141)] + [(s, 5.40 - 0.005 * (s - 140)) for s in range(141, 220)]


def test_halfoff_rewards_half_at_target_and_a_runner_that_stays_green() -> None:
    sc = _trade_sc("halfoff", target=5.20, runner_target=5.40)
    fills = [_fill(100, "BUY", 500, 5.00), _fill(121, "SELL", 250, 5.20), _fill(150, "SELL", 250, 5.35)]
    r = Drills.grade(sc, fills, PLAN, {}, _tape(RUN))
    assert r["score"] == 100, r["items"]
    all_out = [_fill(100, "BUY", 500, 5.00), _fill(121, "SELL", 500, 5.20)]
    assert Drills.grade(sc, all_out, PLAN, {}, _tape(RUN))["score"] < 70
    fear = [_fill(100, "BUY", 500, 5.00), _fill(104, "SELL", 125, 5.04), _fill(110, "SELL", 125, 5.10),
            _fill(121, "SELL", 125, 5.20), _fill(150, "SELL", 125, 5.35)]
    r = Drills.grade(sc, fear, PLAN, {}, _tape(RUN))
    assert r["score"] < 70 and any("fear" in i["text"] for i in r["items"])


@pytest.mark.parametrize("lag_s, expect", [(1, 100), (4, 85), (7, 65), (20, 35), (-3, 50)])
def test_trigger_grades_entry_latency(lag_s, expect) -> None:
    r = Drills.grade(_trade_sc("trigger"), [_fill(100 + lag_s, "BUY", 500, 5.00)], [], {}, None)
    assert r["score"] == expect


def test_quiz_scoring_is_decision_plus_flag_overlap() -> None:
    cp = Drills._cp(
        "cp1", T0 + 10 * NS, "p", single=Drills._choices((("take", "Take"), ("skip", "Skip"))),
        multi=Drills.FLAW_CHOICES, ok=["skip"], best="skip", labels=["below_vwap", "choppy"],
        w_single=0.6, w_multi=0.4,
    )
    sc = Drills._scenario("faulty", "SYN", "2026-01-02", T0, T0 + 60 * NS, {}, task="", rules=[], checkpoints=[cp])
    perfect = {"cp1": {"choice": "skip", "multi": ["choppy", "below_vwap"]}}
    assert Drills.grade(sc, [], [], perfect, None)["score"] == 100
    half_flags = {"cp1": {"choice": "skip", "multi": ["choppy", "extended"]}}   # Jaccard 1/3
    assert Drills.grade(sc, [], [], half_flags, None)["score"] == round(100 * (0.6 + 0.4 / 3))
    wrong = {"cp1": {"choice": "take", "multi": ["below_vwap", "choppy"]}}
    assert Drills.grade(sc, [], [], wrong, None)["score"] == 40
    r = Drills.grade(sc, [], [], {}, None)
    assert r["score"] == 0 and r["checkpoints"][0]["answered"] is False


def test_sell_quiz_gives_partial_credit_for_the_safer_exit() -> None:
    cp = Drills._cp(
        "s", T0, "p", single=Drills._choices((("hold", "Hold"), ("half", "Half"), ("all", "All"))),
        multi=Drills.SELL_CHOICES, ok=["half", "all"], best="all", labels=["big_red", "flush"],
        w_single=0.7, w_multi=0.3,
    )
    sc = Drills._scenario("sellsignal", "SYN", "2026-01-02", T0, T0 + 60 * NS, {}, task="", rules=[], checkpoints=[cp])
    assert Drills.grade(sc, [], [], {"s": {"choice": "all", "multi": ["big_red", "flush"]}}, None)["score"] == 100
    assert Drills.grade(sc, [], [], {"s": {"choice": "half", "multi": ["big_red", "flush"]}}, None)["score"] == 86
    assert Drills.grade(sc, [], [], {"s": {"choice": "hold", "multi": []}}, None)["score"] == 0


def _cand(sec, flags):
    return {"ts_ns": T0 + sec * NS, "level": 5.0, "trigger_px": 5.01, "stop_px": 4.95, "risk": 0.06, "flags": flags,
            "out": _trade_sc("otad")["hidden"]["trigger"]["out"]}


def test_otad_grades_the_one_trade_spent() -> None:
    cands = [_cand(100, ["choppy", "below_vwap"]), _cand(300, [])]
    sc = Drills._scenario("otad", "SYN", "2026-01-02", T0, T0 + 1800 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"candidates": cands})
    best = [_fill(301, "BUY", 500, 5.01), _fill(330, "SELL", 500, 5.10)]
    assert Drills.grade(sc, best, [], {}, None)["score"] == 100
    chased = [_fill(101, "BUY", 500, 5.01), _fill(130, "SELL", 500, 5.10)]
    assert Drills.grade(sc, chased, [], {}, None)["score"] == 30          # spent it on a C
    two = best + [_fill(500, "BUY", 500, 5.2), _fill(520, "SELL", 500, 5.1)]
    assert Drills.grade(sc, two, [], {}, None)["score"] == 65             # one extra trade
    assert Drills.grade(sc, [], [], {}, None)["score"] == 70              # let the A+ go


def test_aftermath_penalizes_sizing_up_and_revenge() -> None:
    cands = [_cand(100, []), _cand(400, [])]
    sc = Drills._scenario("aftermath", "SYN", "2026-01-02", T0, T0 + 1200 * NS, Drills.clean_params({}),
                          task="", rules=[], context="big win", hidden={"candidates": cands, "context": "win"})
    clean = [_fill(101, "BUY", 500, 5.01), _fill(130, "SELL", 500, 5.10)]
    assert Drills.grade(sc, clean, [], {}, None)["score"] == 100
    big = [_fill(101, "BUY", 1500, 5.01), _fill(130, "SELL", 1500, 4.95), _fill(160, "BUY", 500, 5.0), _fill(170, "SELL", 500, 4.9)]
    r = Drills.grade(sc, big, [], {}, None)
    texts = " ".join(i["text"] for i in r["items"])
    assert "Sized above 500" in texts and "revenge" in texts
    assert r["score"] < 40
    assert Drills.grade(sc, [], [], {}, None)["score"] == 100


def test_walkaway_counts_trades_after_the_rule_trips() -> None:
    sc = Drills._scenario("walkaway", "SYN", "2026-01-02", T0, T0 + 2400 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"candidates": []})
    losers = []
    for i in range(3):
        losers += [_fill(100 + 100 * i, "BUY", 100, 5.00), _fill(150 + 100 * i, "SELL", 100, 4.95)]
    assert Drills.grade(sc, losers, [], {}, None)["score"] == 100
    one_more = losers + [_fill(500, "BUY", 100, 5.0), _fill(520, "SELL", 100, 4.9)]
    r = Drills.grade(sc, one_more, [], {}, None)
    assert r["score"] == 60 and any("3 losing trades" in i["text"] for i in r["items"])


def test_algopop_chase_versus_confirmation() -> None:
    pop = {"ts_ns": T0 + 100 * NS, "base_px": 4.0, "peak_px": 5.0, "round_trip": True, "confirm_ts_ns": T0 + 400 * NS}
    sc = Drills._scenario("algopop", "SYN", "2026-01-02", T0, T0 + 700 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"pop": pop, "triggers": []})
    chase = [_fill(105, "BUY", 500, 4.6), _fill(130, "SELL", 500, 4.8)]
    assert Drills.grade(sc, chase, [], {}, None)["score"] == 30           # a winning chase is still a chase
    confirm = [_fill(401, "BUY", 500, 4.5), _fill(430, "SELL", 500, 4.7)]
    assert Drills.grade(sc, confirm, [], {}, None)["score"] == 100
    assert Drills.grade(sc, [], [], {}, None)["score"] == 90


# ---------------- building + the blind view ----------------

def test_build_and_public_view_never_leak_the_session() -> None:
    mined = _mined()
    sc = Drills.build_drill("bailout", lambda: iter([("SYN", "2026-01-02", mined)]), random.Random(1), {})
    assert sc is not None and sc["symbol"] == "SYN"
    trig = sc["hidden"]["trigger"]
    assert sc["start_ns"] < trig["arm_ns"] < trig["ts_ns"] < sc["end_ns"]
    assert sc["alerts"][0]["ts_ns"] == trig["arm_ns"]  # announced when the bar opens, not after it breaks
    shift = 1000 * 7 * 86400 * NS
    pv = Drills.public_view(sc, shift)
    blob = json.dumps(pv)
    assert "SYN" not in blob and "2026-01-02" not in blob
    assert "hidden" not in pv and "moment_keys" not in pv
    assert pv["start_ts_ns"] == sc["start_ns"] - shift
    assert pv["alerts"][0]["ts_ns"] == trig["arm_ns"] - shift
    # A moment already drilled is not served again.
    used = set(sc["moment_keys"])
    again = Drills.build_drill("bailout", lambda: iter([("SYN", "2026-01-02", mined)]), random.Random(1), {}, used)
    assert again is None


def test_execution_drills_only_serve_a_plus_setups() -> None:
    mined = _mined()
    flawed = {**mined, "triggers": [{**t, "flags": ["below_vwap"]} for t in mined["triggers"]]}
    for skill in ("bailout", "stop", "halfoff"):
        assert Drills.build_drill(skill, lambda: iter([("SYN", "2026-01-02", flawed)]), random.Random(1), {}) is None


def test_a_session_already_drilled_is_not_served_again_nearby() -> None:
    mined = _mined()
    trig = mined["triggers"][0]
    sessions = lambda: iter([("SYN", "2026-01-02", mined)])  # noqa: E731
    # Another skill drilled a moment two minutes away in the same session: same scenario, skip it.
    near = {Drills.moment_key("2026-01-02", "SYN", "stop", trig["ts_ns"] - 120 * NS)}
    assert Drills.build_drill("bailout", sessions, random.Random(1), {}, near) is None
    far = {Drills.moment_key("2026-01-02", "SYN", "stop", trig["ts_ns"] - 3600 * NS)}
    assert Drills.build_drill("bailout", sessions, random.Random(1), {}, far) is not None
    # A session never drilled is preferred over one that was.
    other = {**mined}
    got = Drills.build_drill(
        "bailout", lambda: iter([("SYN", "2026-01-02", mined), ("NEW", "2026-01-05", other)]), random.Random(1), {}, far,
    )
    assert got["symbol"] == "NEW"


def _ross_trade(**kw):
    e = T0 + 600 * NS
    r = {
        "id": "vid:1", "day": "2026-01-02", "symbol": "SYN", "session_start_ns": T0,
        "entry_ts_ns": e, "entry_px": 5.00, "timing": "tape",
        "buys": [[e, 5.00, 1000]],
        "sells": [[e + 10 * NS, 5.20, 500], [e + 20 * NS, 5.30, 500]],
        "setup_label": "half_whole_dollar", "his_setup_words": "the five-buck crack",
        "trigger": "broke 5.00", "confirmation_cues": ["big buyer on the bid"],
        "stop_px": 4.90, "stop_basis": "low of the candle", "lesson": None, "management": None,
    }
    r.update(kw)
    return r


def test_ross_drill_builds_blind_and_rotates(monkeypatch, tmp_path: Path) -> None:
    p = tmp_path / "ross.json"
    trades = [_ross_trade(), _ross_trade(id="vid:2", entry_ts_ns=T0 + 4000 * NS)]
    p.write_text(json.dumps({"trades": trades}))
    monkeypatch.setattr(Drills, "ROSS_REPLAYS_PATH", p)
    sc = Drills.build_drill("ross", lambda: iter([]), random.Random(3), {})
    r = sc["hidden"]["ross"]
    assert sc["start_ns"] < r["entry_ts_ns"] < sc["end_ns"]
    assert r["entry_ts_ns"] - sc["start_ns"] >= 90 * NS
    assert "Half/whole dollar" in sc["briefing"]["context"]
    blob = json.dumps(Drills.public_view(sc, 7 * 86400 * NS))
    assert "SYN" not in blob and "5.00" not in blob and "five-buck" not in blob
    again = Drills.build_drill("ross", lambda: iter([]), random.Random(3), {}, set(sc["moment_keys"]))
    assert again["hidden"]["ross"]["id"] != r["id"]
    monkeypatch.setattr(Drills, "ROSS_REPLAYS_PATH", tmp_path / "missing.json")
    assert Drills.build_drill("ross", lambda: iter([]), random.Random(3), {}) is None


def test_ross_grader_scores_entry_then_half_out() -> None:
    r = _ross_trade()
    sc = Drills._scenario("ross", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"ross": r})
    copy = [_fill(601, "BUY", 400, 5.00), _fill(611, "SELL", 200, 5.20), _fill(625, "SELL", 200, 5.30)]
    assert Drills.grade(sc, copy, [], {}, None)["score"] == 100
    late = [_fill(615, "BUY", 400, 5.03), _fill(625, "SELL", 400, 5.25)]
    assert Drills.grade(sc, late, [], {}, None)["score"] == 25 + 12 + 20   # 15s late, 3c worse, half out 15s after him
    held = [_fill(601, "BUY", 400, 5.00)]
    assert Drills.grade(sc, held, [], {}, None)["score"] == 70             # never sold half
    other = [_fill(100, "BUY", 400, 4.80), _fill(130, "SELL", 400, 4.85)]
    assert Drills.grade(sc, other, [], {}, None)["score"] == 0
    rep = Drills.grade(sc, [], [], {}, None)
    assert rep["score"] == 0 and any("His fills" in it["text"] for it in rep["items"])
    no_exit = Drills._scenario("ross", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params({}),
                               task="", rules=[], hidden={"ross": _ross_trade(sells=[])})
    assert Drills.grade(no_exit, copy, [], {}, None)["score"] == 100      # entry only, rescaled


def test_ross_report_shows_video_checked_exits_and_rationale(monkeypatch, tmp_path: Path) -> None:
    e = T0 + 600 * NS
    r = _ross_trade(
        timing="video", verified=True, entry_shares=1000, setup="Break of $5 on the second leg.",
        notes="Leading gainer on news; waited for the flat top.", exit_rationale="It stalled under 5.30.",
        exits=[{"ts": e + 10 * NS, "px": 5.20, "shares": 500, "reason": "into the first squeeze"},
               {"ts": e + 20 * NS, "px": 5.30, "shares": 500, "reason": "stalled"}],
        realized_pnl=250.0,
    )
    sc = Drills._scenario("ross", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"ross": r})
    rep = Drills.grade(sc, [_fill(602, "BUY", 400, 5.00), _fill(611, "SELL", 200, 5.20), _fill(621, "SELL", 200, 5.30)],
                       [], {}, None)
    text = [it["text"] for it in rep["items"]]
    assert rep["score"] == 100  # 2s off a video-checked entry is "with him"
    assert any(t.startswith("His entry (checked on his video): 1000 sh @ $5.00") for t in text)
    assert any("Sold 500 @ $5.20" in t and "into the first squeeze" in t for t in text)
    assert "Why he sold: It stalled under 5.30." in text and "His notes: Leading gainer on news; waited for the flat top." in text
    assert not any(t.startswith("His fills") for t in text)
    monkeypatch.setattr(Drills, "ROSS_REPLAYS_PATH", tmp_path / "ross.json")
    (tmp_path / "ross.json").write_text(json.dumps({"trades": [r]}))
    blob = json.dumps(Drills.public_view(Drills.build_drill("ross", lambda: iter([]), random.Random(0), {}), 0))
    assert "stalled" not in blob and "flat top" not in blob


def test_build_ross_replays_prefers_video_checked_trades(monkeypatch) -> None:
    sys.path.insert(0, str(ROOT / "tools"))
    import build_ross_replays as B

    day = "2026-01-02"
    base = B.clock_ns(day, "09:30:00")[0]
    tape = (np.array([base + k * NS // 2 for k in range(240)], dtype=np.int64),
            np.array([5.00 + 0.01 * (k // 20) for k in range(240)]))
    # 09:30:10 trades 5.01..; no tape-matched archive fill, so the entry snaps to our first 5.01 print that second.
    ts, how = B.snap(day, "09:30:10", 5.01, "B", [], tape)
    assert (ts, how) == (base + 20 * NS // 2, "video")
    fills = [{"ts": base + 10 * NS + 300_000_000, "side": "B", "px": 5.01, "qty": 100, "tape": True, "precise": True}]
    assert B.snap(day, "09:30:10", 5.01, "B", fills, tape) == (fills[0]["ts"], "tape")
    v = {"video_id": "vid", "example_id": "vid:3", "day": day, "symbol": "SYN", "side": "long",
         "setup_label": "micro_pullback", "entry": {"clock": "09:30:10", "px": 5.01, "shares": 900},
         "exits": [{"clock": "09:30:40", "px": 5.03, "shares": 900, "reason": "stalled"}],
         "notes": "n", "exit_rationale": "x", "confidence": "high"}
    rec = B.from_verified(v, None, [], tape)
    assert rec["verified"] and rec["entry_shares"] == 900 and rec["exits"][0]["reason"] == "stalled"
    assert rec["sells"] == [[base + 80 * NS // 2, 5.03, 900]]
    assert B.from_verified({**v, "entry": {"clock": "09:30", "px": 5.01}}, None, [], tape) is None  # minute-only clock


def test_quiz_view_hides_answers_and_outcomes() -> None:
    cp = Drills._cp("cp1", T0 + 10 * NS, "p", single=[{"id": "a", "label": "A"}], ok=["a"], best="a",
                    outcome="it ripped", explain=["x"])
    sc = Drills._scenario("backside", "SYN", "2026-01-02", T0, T0 + 60 * NS, {}, task="", rules=[], checkpoints=[cp])
    v = Drills.public_view(sc, 0)["checkpoints"][0]
    assert set(v) == {"id", "ts_ns", "prompt", "choices"}


def test_ross_setup_drills_only_serve_their_setup(monkeypatch, tmp_path: Path) -> None:
    p = tmp_path / "ross.json"
    trades = [
        _ross_trade(id="a", setup_label="dip_buy"),
        _ross_trade(id="b", setup_label="half_whole_dollar", entry_ts_ns=T0 + 4000 * NS),
        _ross_trade(id="c", setup_label="first_pullback", entry_ts_ns=T0 + 8000 * NS),
    ]
    p.write_text(json.dumps({"trades": trades}))
    monkeypatch.setattr(Drills, "ROSS_REPLAYS_PATH", p)
    for seed in range(8):
        sc = Drills.build_drill("ross_dip", lambda: iter([]), random.Random(seed), {})
        assert sc["skill"] == "ross_dip" and sc["hidden"]["ross"]["id"] == "a"
    pb = Drills.build_drill("ross_pullback", lambda: iter([]), random.Random(0), {})
    assert pb["hidden"]["ross"]["id"] == "c"
    assert Drills.build_drill("ross_news", lambda: iter([]), random.Random(0), {}) is None
    timed = Drills.build_drill("ross_dip", lambda: iter([]), random.Random(0), {"ross_bailout": True})
    assert any("Breakout or bailout" in r and "5c" in r for r in timed["briefing"]["rules"])  # half his 10c stop
    # One entry drilled under its setup drill counts as drilled for the generic Ross drill too.
    used = set(Drills.build_drill("ross_dip", lambda: iter([]), random.Random(0), {})["moment_keys"])
    assert {Drills.build_drill("ross", lambda: iter([]), random.Random(s), {}, used)["hidden"]["ross"]["id"]
            for s in range(10)} <= {"b", "c"}


def _ross_minute_trade(**kw):
    lo = T0 + 600 * NS
    r = _ross_trade(
        id="vid:9", timing="minute", precision="minute", entry_ts_ns=lo, entry_window_ns=[lo, lo + 60 * NS],
        entry_shares=1000, buys=[[lo, 5.00, 1000]], sells=[[lo + 120 * NS, 5.30, 0]],
        exits=[{"ts": lo + 120 * NS, "ts_hi": lo + 180 * NS, "px": 5.30, "shares": 0, "reason": "into the squeeze"}],
        untimed_exits=["Rest stopped out"],
    )
    r.update(kw)
    return r


def test_ross_minute_drill_grades_against_his_narrated_minute(monkeypatch, tmp_path: Path) -> None:
    p = tmp_path / "ross.json"
    p.write_text(json.dumps({"trades": [_ross_trade(id="sec"), _ross_minute_trade(id="min", entry_ts_ns=T0 + 4000 * NS,
                                                                                 entry_window_ns=[T0 + 4000 * NS, T0 + 4060 * NS])]}))
    monkeypatch.setattr(Drills, "ROSS_REPLAYS_PATH", p)
    for seed in range(6):
        assert Drills.build_drill("ross", lambda: iter([]), random.Random(seed), {})["hidden"]["ross"]["id"] == "sec"
        assert Drills.build_drill("ross_minute", lambda: iter([]), random.Random(seed), {})["hidden"]["ross"]["id"] == "min"
    assert {Drills.build_drill("ross_halfdollar", lambda: iter([]), random.Random(s), {})["hidden"]["ross"]["id"]
            for s in range(12)} == {"sec", "min"}  # the setup drills use both timings
    sc_min = Drills.build_drill("ross_minute", lambda: iter([]), random.Random(0), {})
    assert any("to the minute" in r for r in sc_min["briefing"]["rules"])

    sc = Drills._scenario("ross_minute", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"ross": _ross_minute_trade()})
    inside = [_fill(640, "BUY", 400, 5.00), _fill(750, "SELL", 400, 5.28)]
    rep = Drills.grade(sc, inside, [], {}, None)
    assert rep["score"] == 100
    text = [it["text"] for it in rep["items"]]
    assert any(t.startswith("His entry (as he narrated it, to the minute): 1000 sh @ $5.00") for t in text)
    assert "Also: Rest stopped out" in text
    # 45s past his minute (35s past the 10s slack): 20; 4c over (under 3 ticks): 12; half out 40s late: 10.
    late = [_fill(705, "BUY", 400, 5.04), _fill(830, "SELL", 400, 5.28)]
    assert Drills.grade(sc, late, [], {}, None)["score"] == 20 + 12 + 10
    assert Drills.grade(sc, [_fill(900, "BUY", 400, 5.00)], [], {}, None)["score"] == 0  # 4 minutes off


def test_drills_on_nasdaq_only_days_say_so() -> None:
    old = Drills._scenario("ross", "SYN", "2023-05-01", T0, T0 + 60 * NS, {}, task="", rules=["r"])
    new = Drills._scenario("ross", "SYN", "2024-07-01", T0, T0 + 60 * NS, {}, task="", rules=["r"])
    assert any("Nasdaq prints only" in r for r in old["briefing"]["rules"]) and new["briefing"]["rules"] == ["r"]


def test_build_ross_replays_reads_tape_fills_and_narrated_minutes(tmp_path: Path) -> None:
    sys.path.insert(0, str(ROOT / "tools"))
    import build_ross_replays as B

    day = "2026-01-02"
    base = B.clock_ns(day, "09:30:00")[0]
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "round_trip_fills.csv").write_text(
        "date,ticker,side,px,qty,clock,ts,tape\n"
        f"{day},SYN,B,5.01,100,09:30:10,,False\n"
    )
    (tmp_path / "data" / "tape_fills.csv").write_text(
        "date,ticker,video,rt,side,px,qty,clock,tape_ts,how,nprints,bid,ask,at,time\n"
        f"{day},SYN,v,0,B,5.01,100,09:30:10,{base + 10 * NS + 400_000_000},exact,1,5.00,5.01,ask,\n"
        f"{day},SYN,v,0,S,5.10,100,09:30:40,{base + 99 * NS},sweep,3,5.09,5.10,ask,\n"
        f"{day},SYN,v,0,S,5.20,100,09:31:05,,none,0,,,,\n"
    )
    fills = B.load_fills(tmp_path)[(day, "SYN")]
    # The buy in both files is kept once, with the tape time; a tape time far off his clock is not trusted.
    assert [(f["side"], f["ts"], f["tape"]) for f in fills] == [
        ("B", base + 10 * NS + 400_000_000, True), ("S", base + 40 * NS, False), ("S", base + 65 * NS, False),
    ]
    tape = (np.array([base + k * NS for k in range(300)], dtype=np.int64), np.array([5.00 + 0.001 * k for k in range(300)]))
    ex = {"example_id": "v:2", "date": day, "ticker": "SYN", "setup_label": "dip_buy",
          "entry": {"clock": "09:31", "px": 5.08, "qty": 500},
          "exits": [{"clock": "09:33", "px": 5.25, "qty": None, "reason": "first target"},
                    {"clock": None, "px": None, "qty": 200, "reason": "rest held"}]}
    rec = B.from_narration(ex, tape)
    assert rec["precision"] == "minute" and rec["entry_window_ns"] == [base + 60 * NS, base + 120 * NS]
    assert rec["sells"] == [[base + 180 * NS, 5.25, 0]] and rec["untimed_exits"] == ["Rest held"]
    assert B.from_narration({**ex, "entry": {"clock": "09:31", "px": 9.0}}, tape) == "narrated_entry_not_on_our_tape"
    assert B.from_narration({**ex, "entry": {"clock": None, "px": 5.08}}, tape) == "no_timed_entry_fill"


def test_build_ross_replays_times_entries_off_his_screen(tmp_path: Path) -> None:
    sys.path.insert(0, str(ROOT / "tools"))
    import build_ross_replays as B

    day = "2026-01-02"
    base = B.clock_ns(day, "09:30:00")[0]
    tape = (np.array([base + k * NS for k in range(300)], dtype=np.int64), np.array([5.00 + 0.001 * k for k in range(300)]))
    ex = {"example_id": "v:4", "date": day, "ticker": "SYN", "setup_label": "dip_buy",
          "entry": {"clock": "09:30", "px": 5.00, "qty": 500},
          "exits": [{"clock": "09:30", "px": 5.04, "qty": 300, "reason": "first pop"},
                    {"clock": "09:33", "px": 5.18, "qty": 600, "reason": "into the squeeze"}]}
    s = {"ts": base + 10 * NS + 250_000_000, "px": 5.01, "qty": 900, "timing": "tape",
         "source": "execution log", "video_id": "v"}
    rec = B.from_seconds(ex, s, [], tape)
    assert rec["precision"] == "second" and rec["exit_precision"] == "minute" and rec["entry_shares"] == 900
    assert rec["entry_ts_ns"] == s["ts"] and rec["buys"] == [[s["ts"], 5.01, 900]]
    # an exit narrated in the entry's own minute starts at the entry, not before it
    assert rec["sells"] == [[s["ts"], 5.04, 300], [base + 180 * NS, 5.18, 600]]
    sold = [{"ts": base + 70 * NS, "side": "S", "px": 5.07, "qty": 900, "tape": True, "precise": True}]
    rec = B.from_seconds(ex, s, sold, tape)
    assert rec["exit_precision"] == "second" and rec["sells"] == [[base + 70 * NS, 5.07, 900]] and rec["exits"] == []
    assert B.from_seconds(ex, {**s, "px": 9.0}, [], tape) == "second_entry_not_on_our_tape"
    p = tmp_path / "secs.json"
    p.write_text(json.dumps({"entries": {
        "v:4": {"entry_ts_ns": s["ts"], "px": 5.01, "qty": 900, "timing": "tape", "source": "execution log"},
        "v:5": {"entry_ts_ns": s["ts"], "px": 5.01, "qty": 900, "timing": "screen", "on_our_tape": False},
    }}))
    assert set(B.load_seconds(p)) == {"v:4"}


def test_build_ross_replays_reads_youtube_recap_trades(tmp_path: Path) -> None:
    sys.path.insert(0, str(ROOT / "tools"))
    import build_ross_replays as B

    day = "2026-01-02"
    base = B.clock_ns(day, "09:30:00")[0]
    tape = (np.array([base + k * NS for k in range(300)], dtype=np.int64), np.array([5.00 + 0.001 * k for k in range(300)]))

    def trade(n, clock, px=5.02, confidence="high"):
        return {"trade_id": f"yt1:{n}", "day": day, "symbol": "SYN", "side": "long", "setup_label": "micro_pullback",
                "entry": {"clock": clock, "px": px, "shares": 2000}, "stop": 4.9, "confidence": confidence,
                "exits": [{"clock": "09:33", "px": 5.18, "shares": 2000, "reason": "into the squeeze"}],
                "notes": "first green day", "realized_pnl": 320.0}

    p = tmp_path / "yt.json"
    p.write_text(json.dumps({"videos": {"yt1": {"title": "Recap", "trades": [
        trade(1, "09:30:20"), trade(2, "09:31"), trade(3, None), trade(4, "09:30:20", confidence="low"),
    ]}}}))
    ex = B.load_youtube(p)
    assert [x["example_id"] for x in ex] == ["yt:yt1:1", "yt:yt1:2", "yt:yt1:3"]
    assert ex[0]["stop"] == {"px": 4.9} and ex[0]["title"] == "Recap"

    rec = B.from_youtube(ex[0], tape)
    # snapped to the first print at his price inside the second his screen showed
    assert rec["precision"] == "second" and rec["entry_ts_ns"] == base + 20 * NS and rec["source"] == "youtube"
    assert rec["entry_shares"] == 2000 and rec["sells"] == [[base + 180 * NS, 5.18, 2000]] and rec["notes"] == "first green day"
    rec = B.from_youtube(ex[1], tape)
    assert rec["precision"] == "minute" and rec["entry_window_ns"] == [base + 60 * NS, base + 120 * NS]
    assert B.from_youtube(ex[2], tape) == "youtube_entry_untimed"
    pointed = trade(5, "09:31")
    pointed["entry"]["timing_evidence"] = "chart crosshair label 09:31:10 where he points while narrating the entry"
    p.write_text(json.dumps({"videos": {"yt1": {"trades": [pointed]}}}))
    assert B.from_youtube(B.load_youtube(p)[0], tape) == "youtube_entry_untimed"


def test_ross_drill_grades_narrated_exits_by_the_minute_after_a_second_timed_entry() -> None:
    e = T0 + 600 * NS
    r = _ross_trade(timing="screen", precision="second", exit_precision="minute", entry_shares=1000,
                    sells=[[e + 60 * NS, 5.30, 1000]],
                    exits=[{"ts": e + 60 * NS, "ts_hi": e + 120 * NS, "px": 5.30, "shares": 1000, "reason": "squeeze"}])
    sc = Drills._scenario("ross", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params({}),
                          task="", rules=[], hidden={"ross": r})
    # with him to the second, paid his price, half out inside his narrated minute
    rep = Drills.grade(sc, [_fill(602, "BUY", 400, 5.00), _fill(700, "SELL", 400, 5.28)], [], {}, None)
    assert rep["score"] == 100
    text = [it["text"] for it in rep["items"]]
    assert any(t.startswith("His entry (read off his screen, to the second): 1000 sh @ $5.00") for t in text)
    assert any("Half out in his minute" in t for t in text)


def _ross_bail_sc(**params):
    return Drills._scenario("ross_halfdollar", "SYN", "2026-01-02", T0, T0 + 900 * NS, Drills.clean_params(params),
                            task="", rules=[], hidden={"ross": _ross_trade()})


def test_ross_bailout_timer_grades_the_exit_when_it_is_not_working() -> None:
    # Ross's stop is 10c under his 5.00 entry, so working means +5c inside 10s.
    stall = _tape([(600 + s, 5.00 + 0.01 * (s % 2)) for s in range(0, 120)])
    bailed = [_fill(601, "BUY", 400, 5.00), _fill(612, "SELL", 400, 4.99)]
    held = [_fill(601, "BUY", 400, 5.00), _fill(611, "SELL", 200, 5.00), _fill(680, "SELL", 200, 4.99)]
    on, off = _ross_bail_sc(ross_bailout=True), _ross_bail_sc()
    assert Drills.grade(on, bailed, [], {}, stall)["score"] == 100        # flat 1s after the deadline
    assert Drills.grade(on, held, [], {}, stall)["score"] == 70           # never flat until 69s past it
    assert Drills.grade(off, held, [], {}, stall)["score"] == 100         # timer off: half out with Ross is enough
    # Working: the half-out comparison applies, and bailing before the timer caps the exit points.
    rip = _tape([(600 + s, 5.00 + 0.02 * s) for s in range(0, 120)])
    copy = [_fill(601, "BUY", 400, 5.00), _fill(611, "SELL", 200, 5.20), _fill(625, "SELL", 200, 5.30)]
    assert Drills.grade(on, copy, [], {}, rip)["score"] == 100
    scared = [_fill(601, "BUY", 400, 5.00), _fill(605, "SELL", 400, 5.02)]
    assert Drills.grade(on, scared, [], {}, rip)["score"] == 50 + 20 + 20


def test_randomizer_favors_unpracticed_and_weak_skills() -> None:
    rng = random.Random(0)
    strong = {s["id"]: [100.0] * 5 for s in Drills.SKILLS}
    weak = dict(strong, stop=[10.0] * 5)
    draws = [Drills.pick_skill(rng, weak) for _ in range(4000)]
    share = draws.count("stop") / len(draws)
    assert share > 3 * (1 / len(Drills.SKILLS))
    fresh = dict(strong)
    del fresh["otad"]
    draws = [Drills.pick_skill(rng, fresh) for _ in range(4000)]
    assert draws.count("otad") > draws.count("stop") * 3
    # The per-setup Ross drills are picked by hand; the generic Ross drill stands in for them.
    assert not any(d in Drills.ROSS_FAMILY_LABELS for d in draws) and "ross" in Drills.random_skill_ids()


def test_params_are_clamped() -> None:
    p = Drills.clean_params({"base_size": -5, "bailout_s": 999, "max_loss": "abc"})
    assert p["base_size"] == 1 and p["bailout_s"] == 30 and p["max_loss"] == Drills.DEFAULT_PARAMS["max_loss"]
    assert p["ross_bailout"] is False
    assert Drills.clean_params({"ross_bailout": True})["ross_bailout"] is True
    assert Drills.clean_params({"ross_bailout": "false"})["ross_bailout"] is False


def test_every_skill_has_a_builder_a_grader_and_journal_evidence() -> None:
    ids = [s["id"] for s in Drills.SKILLS]
    assert len(ids) == len(set(ids)) == 20
    for s in Drills.SKILLS:
        assert s["id"] in Drills._BUILDERS
        assert s["kind"] == "quiz" or s["id"] in Drills._GRADERS
        assert s["why"], s["id"]


# ---------------- API ----------------

fastapi_testclient = pytest.importorskip("fastapi.testclient")
Simulator = pytest.importorskip("Simulator")


@pytest.fixture()
def client(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(Simulator, "_practice_root", lambda: tmp_path / "practicesessions")
    monkeypatch.setattr(Simulator, "_BLIND_SESSIONS", {})
    mined = _mined()
    pts = _session_points()
    tape = Drills.make_tape([t for t, _ in pts], [p for _, p in pts], [2000] * len(pts))
    monkeypatch.setattr(
        Simulator, "_drill_session_source", lambda *a, **k: (lambda: iter([("SYN", "2026-01-02", mined)]))
    )
    monkeypatch.setattr(Simulator, "_drill_tape", lambda *a, **k: tape)
    monkeypatch.setattr(Simulator, "_drill_book_fn", lambda *a, **k: None)
    return fastapi_testclient.TestClient(Simulator.APP)


def test_drill_api_round_trip(client) -> None:
    r = client.get("/api/drills/skills")
    assert r.status_code == 200 and len(r.json()["skills"]) == 20

    r = client.post("/api/drills/start", json={"skill": "bailout"})
    assert r.status_code == 200, r.text
    v = r.json()
    assert v["alias"].startswith("SIM-") and v["skill"] == "bailout"
    assert "SYN" not in json.dumps(v) and "2026-01-02" not in json.dumps(v)
    assert not client.get("/api/drills/history").json()["drills"]  # unfinished drills stay hidden

    shift = Simulator._blind_lookup(v["alias"])["shift_ns"]
    trig_blind = T0 + 1046 * NS - shift
    fills = [
        {"ts_ns": trig_blind + NS, "side": "BUY", "qty": 500, "price": 5.42, "fee": 0},
        {"ts_ns": trig_blind + 40 * NS, "side": "SELL", "qty": 500, "price": 5.60, "fee": 0},
    ]
    r = client.post("/api/drills/finish", json={"drill_id": v["drill_id"], "fills": fills, "plans": [], "answers": {}})
    assert r.status_code == 200, r.text
    rep = r.json()
    assert rep["score"] == 100 and rep["passed"]
    assert rep["reveal"]["symbol"] == "SYN" and rep["reveal"]["day"] == "2026-01-02"
    assert Simulator._blind_lookup(v["alias"])["revealed"] is True

    again = client.post("/api/drills/finish", json={"drill_id": v["drill_id"], "fills": []}).json()
    assert again["score"] == 100  # the first grade stands

    hist = client.get("/api/drills/history").json()["drills"]
    assert [h["drill_id"] for h in hist] == [v["drill_id"]]
    skills = {s["id"]: s for s in client.get("/api/drills/skills").json()["skills"]}
    assert skills["bailout"]["attempts"] == 1 and skills["bailout"]["last_score"] == 100

    # That moment has been drilled; with nothing else in the corpus there is no second bailout drill.
    assert client.post("/api/drills/start", json={"skill": "bailout"}).status_code == 404


def test_drill_api_rejects_bad_input(client) -> None:
    assert client.post("/api/drills/start", json={"skill": "nope"}).status_code == 400
    assert client.post("/api/drills/finish", json={"drill_id": "../../etc"}).status_code == 400
    assert client.post("/api/drills/finish", json={"drill_id": "dr-20260101-000000-abcd"}).status_code == 404
