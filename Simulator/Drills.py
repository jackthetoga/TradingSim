"""
Simulator/Drills.py

Skill drills: practice scenarios mined from the replay corpus for the specific weaknesses named in
the trading plan and journal (RCTrader/Trading Strategy 10-19-24.rtf).

A drill is a blind replay segment chosen because it contains one kind of moment -- a breakout that
stalls, a stop that gets hit, an algo pop, a backside bounce -- together with the rule the plan says
to apply there. Everything that reveals how the moment turned out stays server-side: the client
receives the alias, the blind clock, the briefing and the times to pause at. The grade is computed
afterwards from the user's fills, declared plans and answers against labels mined from the tape.

The labels are rule labels, not ground truth. "Extended", "choppy" or "stalling" are thresholds on
the tape chosen to match the plan's wording, and every one is spelled out in FLAGS / SELL_SIGNALS so
a disagreement can be argued with rather than taken on faith. Outcomes are reported next to the
process grade but never change it: a valid setup that fails still grades as valid, and a chase that
happens to win still grades as a chase.

Only the tape (time, price, size) is needed to mine a session. Buy/sell pressure uses the tick rule
because the trades files carry no aggressor side. Book-based labels (spread, a big seller on the
ask) are computed only for the moments a drill actually uses, through a callback supplied by the
server, since loading MBP-10 for every session in the corpus would take far longer than a drill.
"""

from __future__ import annotations

import json
import math
import random
import sys
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

import numpy as np

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)

MINER_VERSION = 1

NS = 1_000_000_000
M1 = 60 * NS
S10 = 10 * NS

# Forward horizons (seconds) at which a trigger's best/worst excursion is stored.
HORIZONS_S = (3, 5, 10, 15, 20, 30, 60, 120, 300)

# A session needs at least this many prints to be worth mining.
MIN_PRINTS = 400


# ---------------------------------------------------------------- vocabulary
#
# Setup flaws and danger signals share one vocabulary. Each entry is (label, rule). The rule text
# is shown in the drill report so the threshold behind a label is never hidden.

FLAGS: Dict[str, Tuple[str, str]] = {
    "below_vwap": ("Below VWAP", "trigger price is under the session VWAP"),
    "macd_closed": ("MACD closed (backside)", "1m MACD line is under its signal line"),
    "late_pullback": ("3rd+ pullback", "third or later first-candle-new-high since price last closed a 1m bar under VWAP"),
    "extended": ("Extended from 9 EMA", "price is more than 3 ATR or 12% above the 1m 9 EMA"),
    "choppy": ("Choppy", "1m efficiency ratio over the last 10 bars is under 0.20 (net move / distance travelled)"),
    "heavy_pullback_volume": ("Heavy volume on the pullback", "pullback bars average more volume than the push into the high"),
    "deep_pullback": ("Deep pullback", "pullback gave back more than 70% of the up-leg"),
    "resistance_overhead": ("High of day right overhead", "the high of day sits less than one risk unit above the trigger (double-top risk)"),
    "recent_jackknife": ("Recent jackknife", "in the last 10 minutes, a drop of 12%+ and 3+ ATR inside 60 seconds"),
    "big_red_candle": ("Big red candle", "one of the last 3 completed 1m bars is red, 2+ ATR tall and closed in its bottom quarter"),
    "topping_tail": ("Topping tail", "the swing-high or prior 1m bar has an upper wick over 60% of a 1+ ATR range"),
    "wide_stop": ("Stop too wide", "risk to the structural stop is over $0.20 or 4% of price"),
    "price_range": ("Outside $1.50-$10", "the plan's price pillar"),
    "thin": ("Thin volume", "fewer than 40,000 shares traded in the last 5 minutes"),
    "wide_spread": ("Wide spread", "bid/ask spread over $0.05 and 0.8% of price (Level 2)"),
    "ask_wall": ("Big seller on the ask", "an ask level within 2% of the inside holds 5x the median ask size and 2,000+ shares (Level 2)"),
}

# Flags that describe the moment (danger signals) as opposed to the trade plan or the stock.
DANGER_FLAGS = (
    "extended", "late_pullback", "below_vwap", "macd_closed", "big_red_candle", "topping_tail",
    "heavy_pullback_volume", "choppy", "recent_jackknife", "resistance_overhead", "wide_spread", "ask_wall",
)

SELL_SIGNALS: Dict[str, Tuple[str, str]] = {
    "topping_tail": ("Topping tail", "a 10s bar at the high of the move with an upper wick over 60% of a 1.5x-normal range"),
    "big_red": ("Big red candle", "a red 10s bar 2x the normal range that closed in its bottom 30%"),
    "red_burst": ("Burst of red on the tape", "selling (downticks) 3x the buying in one 10s bar on 1.5x normal volume"),
    "stall": ("Stalling out", "30s+ without a new high while volume dropped below half of the push"),
    "lost_ema": ("Lost the 10s 9 EMA", "a 10s close under the 9 EMA after 3+ bars above it"),
    "flush": ("Quick flush", "a drop of one risk unit or 3% inside 20 seconds"),
}


# ---------------------------------------------------------------- skills
#
# The first eight are the skills asked for; the last five are recurring failure patterns from the
# journal that the first eight do not cover. `why` quotes the journal (dates as written there).

SKILLS: List[Dict[str, Any]] = [
    {
        "id": "bailout", "name": "Breakout or bailout", "kind": "trade", "source": "requested",
        "summary": "Take the break, then give it N seconds. If it has not gone your way, get out before it breaks down.",
        "why": [
            "Plan: \"Give the stock 10 seconds to move up. If it doesn't, get out before it breaks down!\"",
            "Aug 1: \"I need to breakout or bailout every single time. If it doesn't work within 5 seconds, we need to get out because the breakout is rotten.\"",
            "Jun 10: \"holding my losers too long; I need to breakout or bailout. if it doesn't work in 15 seconds, just get out.\"",
        ],
    },
    {
        "id": "stop", "name": "Respect the stop", "kind": "trade", "source": "requested",
        "summary": "Declare the stop before you buy. When price hits it, you are out within seconds. No adding down, no moving it.",
        "why": [
            "May 27: \"NOT ESTABLISHING STOPLOSS BEFORE ENTERING, THEN NOT RESPECTING / EXECUTING THIS STOPLOSS\"",
            "Jun 26: \"when ASPI broke down to 4.16, I averaged down instead of taking my loss.\" (-$273, biggest loss)",
            "Jul 30: \"on BGLC ... didn't stop at my stop loss instead waited longer and lost more.\"",
        ],
    },
    {
        "id": "halfoff", "name": "Take half off at the target", "kind": "trade", "source": "requested",
        "summary": "Declare a 2:1 target. When it prints, sell half. Hold the rest for 2x the target with the stop at breakeven.",
        "why": [
            "Plan: \"Take half off at the decided take-profit point. Let the other half ride until we've reached 2x profit point.\"",
            "Apr 7: \"if I had sold half then sold the other half later, I could've had more like $110.\"",
            "Jul 30: \"I'm selling 1/4 after a few cents of profit which is destroying my P/L ratio\"",
            "Apr 25: \"stop doing 3 tranches and instead sell half, then sell the other half.\"",
        ],
    },
    {
        "id": "faulty", "name": "Spot the faulty setup", "kind": "quiz", "source": "requested",
        "summary": "At each trigger, decide A+ (take) or skip, and name every flaw you see.",
        "why": [
            "Mar 25: \"I am conscious that the setup is not perfect ... choppy price action, lack of followthrough volume, more red than green volume. But then I ask myself 'what if this is the only opportunity I get today?'\"",
            "6/11/26: \"PPCB. 1m pullback below the VWAP. not an A+ setup because it was below VWAP.\"",
            "Jul 30: \"on BGLC I took a trade for the new high even though I knew it was choppy\"",
        ],
    },
    {
        "id": "danger", "name": "Name the danger signals", "kind": "quiz", "source": "requested",
        "summary": "At each pause, tick every danger signal on the chart and Level 2 right now (or none).",
        "why": [
            "Plan, Danger Signals: extended from the 9 EMA, 3rd or 4th pullback, big red candles, backside of the move, topping tails, diverging volume.",
            "Jun 30: \"failed to assess danger on lvl2 before entering ONEG\"",
            "Apr 9: \"failed to realize the risk of a double top forming on the chart.\"",
            "From 6/18/26 on: \"If you see a jackknife, RUN AWAY.\"",
        ],
    },
    {
        "id": "sellsignal", "name": "Read the sell signal", "kind": "quiz", "source": "requested",
        "summary": "You are already long. At each pause: hold, sell half or sell all, and say what you see.",
        "why": [
            "Room for improvement: \"Ross sees signs of weakness much more quickly than I do: volume not coming through, price action stalling out. if it stalls out, we bail out.\"",
            "7/22/26: \"Got into LABT at 6.90, rode it up to 7.25 but I was too slow to take profit, took a small loss.\"",
            "Jun 30: \"could've taken profit when the GNLN started moving slowly. instead I let it come back to my breakeven.\"",
        ],
    },
    {
        "id": "otad", "name": "Only the best trade (OTAD)", "kind": "trade", "source": "requested",
        "summary": "One trade allowed in this stretch. Spend it on the best setup, or on nothing.",
        "why": [
            "Plan: \"if I could only take 1 trade today, would it be this one?\"",
            "Mar 25: \"My typical pattern is to overtrade by taking the first B or C quality setup, because I'm bored/impatient.\"",
            "7/27/26: \"I've traded 5 stocks today. DCOY was a totally impulsive trade with no setup.\"",
        ],
    },
    {
        "id": "aftermath", "name": "Discipline after a big win or loss", "kind": "trade", "source": "requested",
        "summary": "You have just had a big result. Trade this stretch exactly as if you had not: same size, same standards.",
        "why": [
            "7/21/26: \"After I was up to $680, I became emotionally activated and tilted ... started being too slow to cut my losses\"",
            "7/27/26: \"making 681 on Tuesday made me feel cocky and confident and greedy which makes me bypass my rules\"",
            "Jul 15: \"These losses made me feel worse, so I doubled my position size into a big loss. ... Revenge trading.\"",
        ],
    },
    {
        "id": "backside", "name": "Front side or backside", "kind": "quiz", "source": "journal",
        "summary": "At each pause, call the side of the move. Longs belong on the front side.",
        "why": [
            "Jul 17: \"On 4 out of 5, I took an initial good trade and made 200-300 dollars, then I proceeded to overtrade the backside of the move and give it all back.\"",
            "Jun 2: \"all of my entries were on the backside of the move\"",
            "6/22/26 (NXTS): \"I was too slow when it was moving up and I was trading the backsides of the move.\"",
        ],
    },
    {
        "id": "algopop", "name": "Don't chase the algo pop", "kind": "trade", "source": "journal",
        "summary": "A stock rips onto the scanner. No buying the spike: wait for the first 1m pullback and the first candle to make a new high.",
        "why": [
            "7/28/26: \"Trigger: seeing a stock shoot up (algo spike) on the scanner and thoughtlessly buying it.\"",
            "7/27/26: \"Impulse traded DCOY on the algo pop and lost 40c per share.\"",
            "Sim 1-16-26 (ADTX, -$244): \"I should've waited for confirmation ... This stock was an algo pop and round trip.\"",
        ],
    },
    {
        "id": "pullbackbuy", "name": "Wait for confirmation, don't buy the pullback", "kind": "quiz", "source": "journal",
        "summary": "At each pause: buy now or wait? Buying a falling 1m pullback into untested support is a wait.",
        "why": [
            "Jul 7: \"new rule: NO BUYING DURING 1m PULLBACKS. WAIT FOR CONFIRMATION\"",
            "Jun 30: \"bought a dip off of false support on GNLN\"",
            "May 13: \"I took 3 dip trades on HCWB and every single one of them failed!\"",
            "6/16/26 (AHMA): \"i gave back money by buying during the pullback, which was foolish.\"",
        ],
    },
    {
        "id": "trigger", "name": "Pull the trigger on the A+", "kind": "trade", "source": "journal",
        "summary": "An A+ first-candle-new-high is forming. Enter the moment it breaks: not early, not 10 seconds late.",
        "why": [
            "Feb 24 (PEPG): \"I was totally paralyzed and couldn't enter ... watching as it moves from 2.40 to 3.12, never entering.\"",
            "6/29/26 (UPC): \"I was afraid to get it. Finally I got in after it had moved up $5\"",
            "7/9/26 (VRAX): \"preempted the 1m new high ... 10c loss.\"",
        ],
    },
    {
        "id": "walkaway", "name": "Walk away on the rules", "kind": "trade", "source": "journal",
        "summary": "A cold, choppy stretch. Trade it if you want, but stop the moment a walkaway rule trips.",
        "why": [
            "Plan, Walkaway Criteria: 3 consecutive losing trades; max loss; giving back more than 50% of profit.",
            "6/9/26: \"down 70 on the day rn. this is beyond my max loss. just took another trade and lost 100.\"",
            "7/23/26: \"If i have one more losing trade I am done for the day ... Traded EHGO again, lost 100.\"",
        ],
    },
    {
        "id": "ross", "name": "Recreate Ross's trade", "kind": "trade", "source": "ross",
        "summary": "Ross Cameron traded this stock in this window. Find his entry and his exit on the tape, then compare fills.",
        "why": [
            "Apr 4: \"I should review my trading videos and compare my entries to Ross's entries.\"",
            "May 20: \"ross always gets in earlier / at a better price than me, need to figure out how to do the same\"",
            "Jun 3: \"Ross is way way way quicker than me to enter stocks, which allows him to get in lower and do much better than me.\"",
            "7/27/26: \"My timing is generally quite poor compared to Ross. His trades work almost instantly 90% of the time.\"",
        ],
    },
]
# Ross's trades by setup: (id, name, summary, archive setup labels). The archive's narrow labels
# are grouped so each family has enough replayable entries to drill.
ROSS_FAMILIES: List[Tuple[str, str, str, Tuple[str, ...]]] = [
    ("ross_halfdollar", "Ross: half/whole dollar breaks",
     "He buys as price clears a half or whole dollar ($5.00, $5.50). Find the level he played and take it with him.",
     ("half_whole_dollar",)),
    ("ross_dip", "Ross: dip buys",
     "He buys a sharp dip into support on a hot stock and sells the bounce. Find the low he bought.",
     ("dip_buy", "ma_pullback")),
    ("ross_pullback", "Ross: pullbacks",
     "First candle to make a new high, micro pullbacks, curls, ABCDs: his continuation entries.",
     ("first_pullback", "micro_pullback", "abcd", "bull_flag", "curl", "cup_handle", "head_shoulders")),
    ("ross_breakout", "Ross: breakouts",
     "VWAP, high-of-day and pivot breaks: he buys as price clears the level.",
     ("vwap_break", "hod_break", "pivot_break", "pulling_away", "blue_sky", "red_to_green", "gap_and_go", "ipo_breakout")),
    ("ross_news", "Ross: breaking news and halts",
     "He buys the instant a headline hits or a halt resumes. Speed is the whole trade.",
     ("breaking_news", "halt_resume")),
]
ROSS_FAMILY_LABELS: Dict[str, Tuple[str, ...]] = {fid: labels for fid, _, _, labels in ROSS_FAMILIES}
_ROSS_WHY = next(s["why"] for s in SKILLS if s["id"] == "ross")
SKILLS += [
    {"id": "ross_minute", "name": "Ross: minute-accurate entries", "kind": "trade", "source": "ross",
     "summary": "Ross narrated the minute he bought and sold this stock. Find the setup inside that minute, take it, "
                "and sell in the minute he did.",
     "why": _ROSS_WHY},
] + [
    {"id": fid, "name": name, "kind": "trade", "source": "ross", "summary": summary, "why": _ROSS_WHY,
     "in_random": False}
    for fid, name, summary, _ in ROSS_FAMILIES
]
SKILL_BY_ID: Dict[str, Dict[str, Any]] = {s["id"]: s for s in SKILLS}


def is_ross_skill(skill: str) -> bool:
    return skill in ("ross", "ross_minute") or skill in ROSS_FAMILY_LABELS


# Before this date the trades file holds XNAS.ITCH prints only (Data/download_day_databento.py).
NASDAQ_ONLY_BEFORE = "2024-07-01"


DEFAULT_PARAMS: Dict[str, Any] = {
    "base_size": 500,     # plan: "Position Size: 500 shares in the simulator"
    "bailout_s": 10,      # plan: "Give the stock 10 seconds to move up"
    "max_loss": 100,      # trader rehab rules: "Max loss of $100"
    "stop_grace_s": 3,
    "ross_bailout": False,  # Ross drills: also grade breakout-or-bailout on the bailout_s timer
}


# ---------------------------------------------------------------- tape + bars

class Tape:
    """Sorted prints plus the running sums every feature needs."""

    def __init__(self, ts: np.ndarray, px: np.ndarray, sz: np.ndarray):
        self.ts = ts
        self.px = px
        self.sz = sz
        self.side = tick_side(px)
        pv = px * sz
        self.cum_pv = np.cumsum(pv)
        self.cum_v = np.cumsum(sz).astype(np.float64)

    def __len__(self) -> int:
        return len(self.ts)

    def idx_at_or_before(self, t: int) -> int:
        return int(np.searchsorted(self.ts, t, side="right")) - 1

    def vwap_at(self, i: int) -> float:
        i = max(0, min(int(i), len(self.ts) - 1))
        return float(self.cum_pv[i] / max(1.0, self.cum_v[i]))

    def window(self, t0: int, t1: int) -> Tuple[int, int]:
        """Print index range [lo, hi) with t0 < ts <= t1."""
        lo = int(np.searchsorted(self.ts, t0, side="right"))
        hi = int(np.searchsorted(self.ts, t1, side="right"))
        return lo, hi


def tick_side(px: np.ndarray) -> np.ndarray:
    """+1 for an uptick (buyer), -1 for a downtick (seller); zero ticks inherit the last direction."""
    n = len(px)
    if n == 0:
        return np.zeros(0, dtype=np.int8)
    d = np.diff(px, prepend=px[0])
    s = np.sign(d).astype(np.int8)
    idx = np.where(s != 0, np.arange(n), 0)
    np.maximum.accumulate(idx, out=idx)
    out = s[idx]
    out[out == 0] = 1
    return out


class Bars:
    """Gap-filled OHLCV bars built from the tape, plus print ranges and tick-side volume per bar."""

    def __init__(self, tape: Tape, tf_ns: int):
        ts, px, sz = tape.ts, tape.px, tape.sz
        b = ts // tf_ns
        b0 = int(b[0])
        n = int(b[-1]) - b0 + 1
        idx = (b - b0).astype(np.int64)
        starts = np.concatenate(([0], np.flatnonzero(np.diff(idx)) + 1))
        ends = np.concatenate((starts[1:], [len(idx)]))
        bi = idx[starts]
        o = np.full(n, np.nan)
        h = np.full(n, np.nan)
        lo = np.full(n, np.nan)
        c = np.full(n, np.nan)
        v = np.zeros(n, dtype=np.float64)
        bv = np.zeros(n, dtype=np.float64)
        o[bi] = px[starts]
        c[bi] = px[ends - 1]
        h[bi] = np.maximum.reduceat(px, starts)
        lo[bi] = np.minimum.reduceat(px, starts)
        v[bi] = np.add.reduceat(sz.astype(np.float64), starts)
        buy = np.where(tape.side > 0, sz, 0).astype(np.float64)
        bv[bi] = np.add.reduceat(buy, starts)
        filled = ~np.isnan(c)
        last = np.where(filled, np.arange(n), 0)
        np.maximum.accumulate(last, out=last)
        cc = c[last]
        empty = ~filled
        o[empty] = cc[empty]
        h[empty] = cc[empty]
        lo[empty] = cc[empty]
        c[empty] = cc[empty]
        self.tf = int(tf_ns)
        self.t = (b0 + np.arange(n, dtype=np.int64)) * tf_ns
        self.o, self.h, self.l, self.c, self.v = o, h, lo, c, v
        self.buy_v = bv
        self.sell_v = v - bv
        self.lo_i = np.searchsorted(ts, self.t, side="left")
        self.hi_i = np.searchsorted(ts, self.t + tf_ns, side="left")
        self.n = n

    def index_of(self, t: int) -> int:
        """Bar containing time t (clamped)."""
        return int(min(self.n - 1, max(0, (int(t) - int(self.t[0])) // self.tf)))


def ema(x: np.ndarray, n: int) -> np.ndarray:
    out = np.empty(len(x), dtype=np.float64)
    if not len(x):
        return out
    a = 2.0 / (n + 1.0)
    acc = float(x[0])
    for i in range(len(x)):
        acc = a * float(x[i]) + (1.0 - a) * acc
        out[i] = acc
    return out


def rolling_mean(x: np.ndarray, n: int) -> np.ndarray:
    """Mean of x[i-n+1 .. i] (shorter at the start)."""
    cs = np.cumsum(np.concatenate(([0.0], np.asarray(x, dtype=np.float64))))
    i = np.arange(1, len(x) + 1)
    lo = np.maximum(0, i - n)
    return (cs[i] - cs[lo]) / (i - lo)


def _sliding_max(x: np.ndarray, n: int) -> np.ndarray:
    """max(x[i-n+1 .. i])."""
    if len(x) == 0:
        return x.copy()
    pad = np.concatenate((np.full(n - 1, -np.inf), x))
    return np.lib.stride_tricks.sliding_window_view(pad, n).max(axis=1)


class Indicators:
    """1m chart state the plan reads: 9 EMA, MACD, ATR, VWAP at each bar close."""

    def __init__(self, bars: Bars, tape: Tape):
        c = bars.c
        self.ema9 = ema(c, 9)
        macd = ema(c, 12) - ema(c, 26)
        self.macd = macd
        self.signal = ema(macd, 9)
        prev_c = np.concatenate(([c[0]], c[:-1]))
        tr = np.maximum(bars.h - bars.l, np.maximum(np.abs(bars.h - prev_c), np.abs(bars.l - prev_c)))
        self.atr = rolling_mean(tr, 14)
        last_print = np.maximum(bars.hi_i - 1, 0)
        self.vwap = tape.cum_pv[last_print] / np.maximum(1.0, tape.cum_v[last_print])
        # Efficiency ratio of the last 10 closes: net move / path length. 1 = straight line, 0 = chop.
        er = np.zeros(bars.n)
        dc = np.abs(np.diff(c, prepend=c[0]))
        cs = np.cumsum(dc)
        for k in range(10, bars.n):
            path = cs[k] - cs[k - 10]
            er[k] = abs(c[k] - c[k - 10]) / path if path > 1e-12 else 0.0
        self.er10 = er


# ---------------------------------------------------------------- shared helpers

def _r(x: Optional[float], nd: int = 4) -> Optional[float]:
    if x is None:
        return None
    x = float(x)
    if not math.isfinite(x):
        return None
    return round(x, nd)


def fmt_px(x: Optional[float]) -> str:
    if x is None:
        return "-"
    x = float(x)
    return f"${x:.4f}" if x < 1.0 else f"${x:.2f}"


def _first(mask: np.ndarray) -> Optional[int]:
    hit = np.flatnonzero(mask)
    return int(hit[0]) if hit.size else None


def _jackknife_series(s10: Bars) -> np.ndarray:
    """Fractional drop from the 60s high to each 10s bar's low."""
    hi6 = _sliding_max(s10.h, 6)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(hi6 > 0, (hi6 - s10.l) / hi6, 0.0)


def _context_flags(
    tape: Tape, m1: Bars, ind: Indicators, jk: np.ndarray, s10: Bars, t: int, price: float
) -> Tuple[List[str], Dict[str, Any]]:
    """
    Danger flags that apply to any moment, computed from 1m bars completed before t and the tape up
    to t. Trigger-specific flags (pullback ordinal, pullback volume, stop width) are added by the
    trigger miner.
    """
    k = m1.index_of(t)
    prev = k - 1
    flags: List[str] = []
    if prev < 1:
        return flags, {}
    i = tape.idx_at_or_before(t)
    vwap = tape.vwap_at(i)
    atr = float(ind.atr[prev]) or 1e-9
    ema9 = float(ind.ema9[prev])
    ext = price - ema9
    if price < vwap:
        flags.append("below_vwap")
    if ind.macd[prev] < ind.signal[prev]:
        flags.append("macd_closed")
    if ext > 3.0 * atr or ext > 0.12 * price:
        flags.append("extended")
    if prev >= 10 and ind.er10[prev] < 0.20:
        flags.append("choppy")
    j_now = s10.index_of(t)
    j_lo = s10.index_of(t - 600 * NS)
    if j_now > j_lo and float(np.max(jk[j_lo:j_now])) >= max(0.12, 3.0 * atr / max(price, 1e-9)):
        flags.append("recent_jackknife")
    for b in range(max(0, prev - 2), prev + 1):
        rng = m1.h[b] - m1.l[b]
        if m1.c[b] < m1.o[b] and rng >= 2.0 * atr and rng > 0 and (m1.c[b] - m1.l[b]) / rng <= 0.25:
            flags.append("big_red_candle")
            break
    if not (1.5 <= price <= 10.0):
        flags.append("price_range")
    lo5 = max(0, prev - 4)
    vol5 = float(m1.v[lo5:prev + 1].sum())
    if vol5 < 40_000:
        flags.append("thin")
    feat = {
        "vwap": _r(vwap), "ema9": _r(ema9), "atr": _r(atr), "ext_atr": _r(ext / atr, 2),
        "er10": _r(ind.er10[prev], 2), "vol5m": int(vol5),
        "macd_open": bool(ind.macd[prev] >= ind.signal[prev]),
    }
    return flags, feat


def _forward(tape: Tape, i0: int, entry: float, stop: float, risk: float, horizon_s: int = 600) -> Dict[str, Any]:
    """How a long entered at `entry` on print i0 would have gone. Hidden from the client."""
    t0 = int(tape.ts[i0])
    lo, hi = tape.window(t0, t0 + horizon_s * NS)
    seg_t = tape.ts[lo:hi]
    seg_p = tape.px[lo:hi]
    out: Dict[str, Any] = {"max_up": [], "max_dn": []}
    for h in HORIZONS_S:
        j = int(np.searchsorted(seg_t, t0 + h * NS, side="right"))
        if j == 0:
            out["max_up"].append(0.0)
            out["max_dn"].append(0.0)
        else:
            out["max_up"].append(_r(float(seg_p[:j].max()) - entry))
            out["max_dn"].append(_r(entry - float(seg_p[:j].min())))

    def _secs(mask: np.ndarray) -> Optional[float]:
        j = _first(mask)
        return None if j is None else _r((int(seg_t[j]) - t0) / NS, 2)

    out["stop_s"] = _secs(seg_p <= stop)
    out["t1r_s"] = _secs(seg_p >= entry + risk)
    out["t2r_s"] = _secs(seg_p >= entry + 2 * risk)
    out["t4r_s"] = _secs(seg_p >= entry + 4 * risk)
    be = None
    if out["t2r_s"] is not None:
        j2 = int(np.searchsorted(seg_t, t0 + int(out["t2r_s"] * NS), side="left"))
        jb = _first(seg_p[j2:] <= entry)
        if jb is not None:
            be = _r((int(seg_t[j2 + jb]) - t0) / NS, 2)
    out["be_after_2r_s"] = be
    j300 = int(np.searchsorted(seg_t, t0 + 300 * NS, side="right"))
    out["px_300s"] = _r(float(seg_p[j300 - 1])) if j300 else _r(entry)
    return out


def up_at(out: Dict[str, Any], secs: float) -> float:
    """Best excursion within the smallest stored horizon >= secs."""
    for h, v in zip(HORIZONS_S, out.get("max_up") or []):
        if h >= secs:
            return float(v or 0.0)
    return float((out.get("max_up") or [0.0])[-1] or 0.0)


def bailout_progress(risk: float) -> float:
    """What 'going your way' means for breakout-or-bailout: half a risk unit, at least 3 cents."""
    return max(0.03, 0.5 * float(risk))


# ---------------------------------------------------------------- miner

def make_tape(ts: Sequence[int], px: Sequence[float], sz: Sequence[int]) -> Tape:
    """Drop unusable prints and sort (incremental downloads leave day files out of order)."""
    ts_a = np.asarray(ts, dtype=np.int64)
    px_a = np.asarray(px, dtype=np.float64)
    sz_a = np.asarray(sz, dtype=np.float64)
    ok = np.isfinite(px_a) & (px_a > 0) & np.isfinite(sz_a) & (sz_a > 0)
    ts_a, px_a, sz_a = ts_a[ok], px_a[ok], sz_a[ok].astype(np.int64)
    if len(ts_a) > 1 and np.any(np.diff(ts_a) < 0):
        order = np.argsort(ts_a, kind="stable")
        ts_a, px_a, sz_a = ts_a[order], px_a[order], sz_a[order]
    return Tape(ts_a, px_a, sz_a)


def mine_tape(ts: Sequence[int], px: Sequence[float], sz: Sequence[int]) -> Dict[str, Any]:
    """
    Find every drillable moment in one symbol-day. All timestamps are real-clock ns; the result is
    plain JSON so it can be cached on disk.
    """
    tape = make_tape(ts, px, sz)
    px_a = tape.px
    empty: Dict[str, Any] = {
        "version": MINER_VERSION, "prints": int(len(tape)), "start_ns": None, "end_ns": None,
        "triggers": [], "pops": [], "dips": [], "sides": [], "sells": [], "stats": {},
    }
    if len(tape) < MIN_PRINTS:
        return empty
    m1 = Bars(tape, M1)
    s10 = Bars(tape, S10)
    if m1.n < 20:
        return empty
    ind = Indicators(m1, tape)
    jk = _jackknife_series(s10)

    triggers = _find_triggers(tape, m1, ind, s10, jk)
    pops = _find_pops(tape, s10, m1, ind, jk, triggers)
    dips = _find_dips(tape, m1, ind)
    sides = _find_sides(tape, m1, ind, s10, jk)
    sells = _find_sell_moments(tape, s10, triggers)

    decisive = [t for t in triggers if t["out"]["stop_s"] is not None or t["out"]["t1r_s"] is not None]
    failed = [
        t for t in decisive
        if t["out"]["stop_s"] is not None and (t["out"]["t1r_s"] is None or t["out"]["stop_s"] < t["out"]["t1r_s"])
    ]
    stats = {
        "triggers": len(triggers),
        "fail_rate": _r(len(failed) / len(decisive), 3) if decisive else None,
        "hod": _r(float(px_a.max())),
        "open_px": _r(float(px_a[0])),
    }
    return {
        **empty,
        "start_ns": int(tape.ts[0]), "end_ns": int(tape.ts[-1]),
        "triggers": triggers, "pops": pops, "dips": dips, "sides": sides, "sells": sells, "stats": stats,
    }


def _find_triggers(tape: Tape, m1: Bars, ind: Indicators, s10: Bars, jk: np.ndarray) -> List[Dict[str, Any]]:
    """
    First 1m candle to make a new high: after one or more 1m bars that failed to exceed the bar
    before them (the pullback), the first print above the prior bar's high. This is the plan's
    primary entry ("Enter as the current candle breaks above the high of the last candle").
    """
    h, lo, o, c, v = m1.h, m1.l, m1.o, m1.c, m1.v
    out: List[Dict[str, Any]] = []
    ordinal = 0
    reset_k = -1
    t_first = int(tape.ts[0])
    for k in range(4, m1.n):
        prev = k - 1
        # Pullback ordinal resets whenever a completed bar closes under VWAP.
        if c[prev] < ind.vwap[prev] and reset_k != prev:
            ordinal = 0
            reset_k = prev
        if v[k] <= 0 or m1.hi_i[k] <= m1.lo_i[k]:
            continue
        if not (h[prev] <= h[prev - 1]):
            continue
        p = prev
        while p - 1 >= 1 and h[p - 1] <= h[p - 2] and prev - p < 5:
            p -= 1
        pb_len = prev - p + 1
        if pb_len > 5:
            continue
        swing = p - 1
        swing_high = float(h[swing])
        prior = h[max(0, swing - 15):swing]
        if prior.size and swing_high < float(prior.max()):
            continue  # the pullback is not off a fresh high
        leg_low = float(lo[max(0, swing - 10):swing + 1].min())
        leg = swing_high - leg_low
        if leg < 0.04 or leg / swing_high < 0.03:
            continue
        level = float(h[prev])
        a, b = int(m1.lo_i[k]), int(m1.hi_i[k])
        hit = _first(tape.px[a:b] > level + 1e-9)
        if hit is None:
            continue
        i_trig = a + hit
        t_trig = int(tape.ts[i_trig])
        if t_trig - t_first < 180 * NS:
            continue
        ordinal += 1
        trigger_px = round(level + 0.01, 4) if level >= 1.0 else round(level + 0.0001, 4)
        pb_low = float(lo[p:prev + 1].min())
        cur_low = float(tape.px[a:i_trig + 1].min())
        min_risk = max(0.02, 0.004 * trigger_px)
        stop = cur_low if trigger_px - cur_low >= min_risk else pb_low
        stop = min(stop, trigger_px - 0.01)
        risk = trigger_px - stop

        flags, feat = _context_flags(tape, m1, ind, jk, s10, t_trig, trigger_px)
        if ordinal >= 3:
            flags.append("late_pullback")
        pb_vol = float(v[p:prev + 1].mean())
        leg_vol = float(v[max(0, swing - 2):swing + 1].mean())
        if leg_vol > 0 and pb_vol > leg_vol:
            flags.append("heavy_pullback_volume")
        depth = swing_high - pb_low
        if leg > 0 and depth / leg > 0.70:
            flags.append("deep_pullback")
        hod = max(float(h[:k].max()), float(tape.px[a:i_trig].max()) if i_trig > a else 0.0)
        room = hod - trigger_px
        if 0 < room < risk:
            flags.append("resistance_overhead")
        atr = float(ind.atr[prev]) or 1e-9
        for bb in (swing, prev):
            rng = h[bb] - lo[bb]
            wick = h[bb] - max(o[bb], c[bb])
            if rng >= atr and rng > 0 and wick / rng > 0.60:
                flags.append("topping_tail")
                break
        if risk > max(0.20, 0.04 * trigger_px):
            flags.append("wide_stop")
        feat.update({
            "pb_len": pb_len, "ordinal": ordinal, "depth_frac": _r(depth / leg if leg > 0 else 0.0, 2),
            "pb_vol_ratio": _r(pb_vol / leg_vol if leg_vol > 0 else 0.0, 2), "hod": _r(hod),
            "room": _r(room), "swing_high": _r(swing_high),
        })
        out.append({
            "ts_ns": t_trig,
            "arm_ns": int(m1.t[k]),
            "trigger_px": _r(trigger_px),
            "level": _r(level),
            "stop_px": _r(stop),
            "risk": _r(risk),
            "flags": sorted(set(flags)),
            "feat": feat,
            "out": _forward(tape, i_trig, trigger_px, stop, risk),
        })
    return out


def _find_pops(
    tape: Tape, s10: Bars, m1: Bars, ind: Indicators, jk: np.ndarray, triggers: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """
    Algo pops: +10% inside 60 seconds on 5x the volume of the five minutes before. This is the
    moment a stock "hits the scanner" and the journal's trigger to chase it.
    """
    out: List[Dict[str, Any]] = []
    vol_prior = rolling_mean(s10.v, 30)
    last_pop = -10**19
    for k in range(40, s10.n):
        base = float(s10.l[k - 5:k + 1].min())
        if base <= 0 or s10.h[k] < base * 1.10:
            continue
        vol60 = float(s10.v[k - 5:k + 1].sum())
        prior = float(vol_prior[k - 6]) * 6.0
        if vol60 < max(5.0 * prior, 20_000):
            continue
        a, b = int(s10.lo_i[k]), int(s10.hi_i[k])
        hit = _first(tape.px[a:b] >= base * 1.10)
        if hit is None:
            continue
        i_pop = a + hit
        t_pop = int(tape.ts[i_pop])
        if t_pop - last_pop < 600 * NS:
            continue
        last_pop = t_pop
        j_base = k - 5 + int(np.argmin(s10.l[k - 5:k + 1]))
        lo2, hi2 = tape.window(t_pop, t_pop + 120 * NS)
        peak_i = lo2 + int(np.argmax(tape.px[lo2:hi2])) if hi2 > lo2 else i_pop
        peak = float(tape.px[peak_i])
        lo3, hi3 = tape.window(int(tape.ts[peak_i]), t_pop + 600 * NS)
        after_min = float(tape.px[lo3:hi3].min()) if hi3 > lo3 else peak
        round_trip = after_min <= base + 0.25 * (peak - base)
        confirm = next(
            (t for t in triggers if t_pop < t["ts_ns"] <= t_pop + 600 * NS), None
        )
        flags, feat = _context_flags(tape, m1, ind, jk, s10, t_pop, float(tape.px[i_pop]))
        out.append({
            "ts_ns": t_pop,
            "base_ns": int(s10.t[j_base]),
            "base_px": _r(base),
            "px": _r(float(tape.px[i_pop])),
            "pct_60s": _r((float(s10.h[k]) / base - 1.0) * 100.0, 1),
            "vol_mult": _r(vol60 / max(1.0, prior), 1),
            "peak_px": _r(peak),
            "after_min_px": _r(after_min),
            "round_trip": bool(round_trip),
            "confirm_ts_ns": confirm["ts_ns"] if confirm else None,
            "flags": sorted(set(flags)),
            "feat": feat,
        })
    return out


def _find_dips(tape: Tape, m1: Bars, ind: Indicators) -> List[Dict[str, Any]]:
    """
    Buying into a 1m pullback: price falling through the prior bar's low into an untested support
    (whole/half dollar, VWAP or 9 EMA) on a stock that set its high in the last 15 minutes. The plan
    says to wait for confirmation here; the outcome shows how often the level actually held.
    """
    out: List[Dict[str, Any]] = []
    first_px = float(tape.px[0])
    last_t = -10**19
    for k in range(15, m1.n):
        prev = k - 1
        a, b = int(m1.lo_i[k]), int(m1.hi_i[k])
        if b - a < 5:
            continue
        hod_k = int(np.argmax(m1.h[:k]))
        hod = float(m1.h[hod_k])
        if k - hod_k > 15 or hod < first_px * 1.15:
            continue
        seg = tape.px[a:b]
        below = _first(seg < m1.l[prev] - 1e-9)
        if below is None:
            continue
        found = None
        for j in range(a + below, b):
            p = float(tape.px[j])
            t = int(tape.ts[j])
            band = max(0.02, 0.003 * p)
            levels = (
                ("half/whole dollar", math.floor(p / 0.5) * 0.5),
                ("VWAP", tape.vwap_at(j)),
                ("9 EMA", float(ind.ema9[prev])),
            )
            for kind, lvl in levels:
                if lvl <= 0 or not (lvl <= p <= lvl + band):
                    continue
                l0, l1 = tape.window(t - 60 * NS, t)
                if l1 <= l0 or float(tape.px[l0:l1].max()) < lvl + 3 * band:
                    continue  # not falling into it
                u0, u1 = tape.window(t - 600 * NS, t - 60 * NS)
                if u1 > u0 and np.any(np.abs(tape.px[u0:u1] - lvl) <= band):
                    continue  # already tested
                found = (j, kind, lvl)
                break
            if found:
                break
        if not found:
            continue
        j, kind, lvl = found
        t = int(tape.ts[j])
        if t - last_t < 300 * NS:
            continue
        last_t = t
        f0, f1 = tape.window(t, t + 180 * NS)
        fp = tape.px[f0:f1]
        bounce = _first(fp >= lvl + max(0.10, 0.02 * lvl))
        brk = _first(fp <= lvl - max(0.05, 0.01 * lvl))
        held = bounce is not None and (brk is None or bounce < brk)
        g0, g1 = tape.window(t, t + 60 * NS)
        p = float(tape.px[j])
        out.append({
            "ts_ns": t,
            "px": _r(p),
            "level": _r(lvl),
            "level_kind": kind,
            "held": bool(held),
            "max_up_60s": _r(float(tape.px[g0:g1].max()) - p) if g1 > g0 else 0.0,
            "max_dn_60s": _r(p - float(tape.px[g0:g1].min())) if g1 > g0 else 0.0,
        })
    return out


def _find_sides(tape: Tape, m1: Bars, ind: Indicators, s10: Bars, jk: np.ndarray) -> List[Dict[str, Any]]:
    """
    Clean front-side and backside moments at 1m bar closes. Ambiguous bars are skipped so the
    quiz label is not a coin flip.

    Front: MACD open, close > 9 EMA > VWAP, high of day inside the last 3 bars, directional.
    Back: high of day 8+ bars old, MACD closed, close under the 9 EMA, lower highs, and a green
    bar -- the bounce that tempts a re-entry.
    """
    out: List[Dict[str, Any]] = []
    last = {"front": -10**19, "back": -10**19}
    first_px = float(tape.px[0])
    for k in range(20, m1.n - 1):
        if m1.v[k] <= 0:
            continue
        hod_k = int(np.argmax(m1.h[:k + 1]))
        hod = float(m1.h[hod_k])
        if hod < first_px * 1.10:
            continue
        c, e9, vw = float(m1.c[k]), float(ind.ema9[k]), float(ind.vwap[k])
        macd_open = ind.macd[k] > ind.signal[k]
        kind = None
        if macd_open and c > e9 > vw and k - hod_k <= 3 and ind.er10[k] >= 0.35 and c >= 0.9 * hod:
            kind = "front"
        elif (
            k - hod_k >= 8 and not macd_open and c < e9 and m1.c[k] > m1.o[k]
            and float(m1.h[k - 4:k + 1].max()) < float(m1.h[k - 9:k - 4].max()) < hod
            and c >= 0.55 * hod
        ):
            kind = "back"
        if kind is None:
            continue
        t = int(m1.t[k]) + M1 + 2 * NS
        if t - last[kind] < 180 * NS:
            continue
        last[kind] = t
        i = tape.idx_at_or_before(t)
        p = float(tape.px[i])
        flags, feat = _context_flags(tape, m1, ind, jk, s10, t, p)
        g0, g1 = tape.window(t, t + 180 * NS)
        out.append({
            "ts_ns": t,
            "kind": kind,
            "px": _r(p),
            "hod": _r(hod),
            "mins_since_hod": int(k - hod_k),
            "flags": sorted(set(flags)),
            "feat": feat,
            "max_up_180s": _r(float(tape.px[g0:g1].max()) - p) if g1 > g0 else 0.0,
            "max_dn_180s": _r(p - float(tape.px[g0:g1].min())) if g1 > g0 else 0.0,
        })
    return out


def _find_sell_moments(tape: Tape, s10: Bars, triggers: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    For each trigger that went in favour, the first 10s bar showing a sign of weakness while the
    trade is in profit (the sell moment), plus an earlier bar at the high of the push with no sign
    (the hold moment).
    """
    out: List[Dict[str, Any]] = []
    rng10 = s10.h - s10.l
    avg_rng = rolling_mean(rng10, 18)
    avg_vol = rolling_mean(s10.v, 18)
    e9 = ema(s10.c, 9)
    for tr in triggers:
        o = tr["out"]
        if o["t1r_s"] is None or (o["stop_s"] is not None and o["stop_s"] < o["t1r_s"]):
            continue
        entry, risk = float(tr["trigger_px"]), float(tr["risk"])
        t0 = int(tr["ts_ns"])
        j0 = s10.index_of(t0) + 1
        j_end = min(s10.n - 1, s10.index_of(t0 + 300 * NS))
        if o["stop_s"] is not None:
            j_end = min(j_end, s10.index_of(t0 + int(o["stop_s"] * NS)))
        run_hi = -1.0
        j_hi = j0
        above = 0
        hold_j = None
        sig_j = None
        sigs: List[str] = []
        for j in range(j0, j_end + 1):
            if s10.h[j] > run_hi:
                run_hi = float(s10.h[j])
                j_hi = j
            base_r = float(avg_rng[j - 1]) if j > 0 else float(rng10[j])
            base_v = float(avg_vol[j - 1]) if j > 0 else float(s10.v[j])
            rngj = float(rng10[j])
            found: List[str] = []
            wick = s10.h[j] - max(s10.o[j], s10.c[j])
            if j == j_hi and rngj > 0 and rngj >= 1.5 * base_r and wick / rngj > 0.60:
                found.append("topping_tail")
            if s10.c[j] < s10.o[j] and rngj > 0 and rngj >= 2.0 * base_r and (s10.c[j] - s10.l[j]) / rngj <= 0.30:
                found.append("big_red")
            if s10.sell_v[j] >= 3.0 * max(1.0, s10.buy_v[j]) and s10.v[j] >= 1.5 * base_v:
                found.append("red_burst")
            if j - j_hi >= 3 and j_hi >= 2:
                push = float(s10.v[j_hi - 2:j_hi + 1].sum())
                now = float(s10.v[j - 2:j + 1].sum())
                if push > 0 and now < 0.5 * push:
                    found.append("stall")
            if s10.c[j] < e9[j] and above >= 3:
                found.append("lost_ema")
            lo20 = float(s10.l[j - 1:j + 1].min())
            hi20 = float(s10.h[j - 1:j + 1].max())
            if hi20 - lo20 >= max(risk, 0.03 * entry) and s10.c[j] < s10.o[j]:
                found.append("flush")
            above = above + 1 if s10.c[j] >= e9[j] else 0
            in_profit = s10.c[j] >= entry + 0.5 * risk or (found and s10.h[j] >= entry + risk)
            if found and in_profit and int(s10.t[j]) - t0 >= 10 * NS:
                sig_j, sigs = j, found
                break
            if not found and j == j_hi and s10.c[j] >= entry + 0.5 * risk and int(s10.t[j]) - t0 >= 10 * NS:
                hold_j = j
        if sig_j is None:
            continue
        t_sig = int(s10.t[sig_j]) + S10 + NS
        i_sig = tape.idx_at_or_before(t_sig)
        p_sig = float(tape.px[i_sig])
        g0, g1 = tape.window(t_sig, t_sig + 60 * NS)
        moment = {
            "trigger_ts_ns": t0,
            "entry_px": _r(entry),
            "risk": _r(risk),
            "stop_px": tr["stop_px"],
            "sell": {
                "ts_ns": t_sig, "px": _r(p_sig), "signals": sigs,
                "max_up_60s": _r(float(tape.px[g0:g1].max()) - p_sig) if g1 > g0 else 0.0,
                "max_dn_60s": _r(p_sig - float(tape.px[g0:g1].min())) if g1 > g0 else 0.0,
            },
            "hold": None,
        }
        if hold_j is not None and sig_j - hold_j >= 2:
            t_h = int(s10.t[hold_j]) + S10 + NS
            i_h = tape.idx_at_or_before(t_h)
            p_h = float(tape.px[i_h])
            h0, h1 = tape.window(t_h, t_sig)
            moment["hold"] = {
                "ts_ns": t_h, "px": _r(p_h),
                "max_up_to_signal": _r(float(tape.px[h0:h1].max()) - p_h) if h1 > h0 else 0.0,
            }
        out.append(moment)
    return out


# ---------------------------------------------------------------- scenario building
#
# A builder searches sessions for the moment its skill needs and returns a scenario on the REAL
# clock. `sessions` is a zero-argument callable returning a fresh iterator of (symbol, day, mined),
# so a builder can make a second pass when its preferred outcome bucket is not found.
#
# Outcome buckets (does this breakout work or stall, does this pop round-trip) are drawn at random
# before the search, so the drill a user gets says nothing about how it ends.

SessionIter = Callable[[], Iterator[Tuple[str, str, Dict[str, Any]]]]
BookFn = Callable[[str, str, List[int]], List[Optional[Dict[str, Any]]]]


def clean_params(p: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    p = p or {}
    out = dict(DEFAULT_PARAMS)

    def _num(key: str, lo: float, hi: float, cast=int) -> None:
        try:
            v = cast(p.get(key, out[key]))
        except (TypeError, ValueError):
            return
        if math.isfinite(float(v)):
            out[key] = cast(min(hi, max(lo, v)))

    _num("base_size", 1, 20_000)
    _num("bailout_s", 3, 30)
    _num("max_loss", 10, 10_000, float)
    _num("stop_grace_s", 1, 10)
    rb = p.get("ross_bailout", out["ross_bailout"])
    out["ross_bailout"] = rb is True or str(rb).strip().lower() in ("1", "true", "on", "yes")
    return out


def moment_key(day: str, symbol: str, skill: str, ts_ns: int) -> str:
    return f"{day}|{symbol}|{skill}|{int(ts_ns)}"


def _cents(x: float) -> str:
    return f"{x * 100:.0f}c" if abs(x) >= 0.01 else f"{x * 100:.1f}c"


def _tradeable(t: Dict[str, Any]) -> bool:
    """A trigger the plan allows: $1.50-$10, liquid, sane stop."""
    return (
        1.5 <= float(t["trigger_px"]) <= 10.0
        and int(t["feat"].get("vol5m") or 0) >= 40_000
        and 0.02 <= float(t["risk"]) <= max(0.20, 0.04 * float(t["trigger_px"]))
    )


def _clean_exec(t: Dict[str, Any]) -> bool:
    """
    Worth practising execution on: an A+ (tradeable, no flaws). A drill that says "buy the break"
    on a B setup teaches the user to take B setups, or wastes the drill when they rightly pass.
    """
    return _tradeable(t) and not t["flags"]


def _won(t: Dict[str, Any]) -> bool:
    o = t["out"]
    return o["t2r_s"] is not None and (o["stop_s"] is None or o["t2r_s"] < o["stop_s"])


def _stopped(t: Dict[str, Any]) -> bool:
    o = t["out"]
    return o["stop_s"] is not None and (o["t1r_s"] is None or o["stop_s"] < o["t1r_s"])


def _book_flags(info: Optional[Dict[str, Any]], price: float) -> List[str]:
    if not info:
        return []
    out = []
    spread = info.get("spread")
    if spread is not None and spread > max(0.05, 0.008 * price):
        out.append("wide_spread")
    if info.get("ask_wall"):
        out.append("ask_wall")
    return out


def _with_book(
    moments: List[Dict[str, Any]], symbol: str, day: str, book_fn: Optional[BookFn], ts_key: str = "ts_ns"
) -> List[Dict[str, Any]]:
    """Copies of the moments with the Level 2 flags added (when a book is available)."""
    if not moments:
        return []
    infos: List[Optional[Dict[str, Any]]] = [None] * len(moments)
    if book_fn is not None:
        try:
            infos = list(book_fn(symbol, day, [int(m[ts_key]) for m in moments]))
        except Exception:
            infos = [None] * len(moments)
    out = []
    for m, info in zip(moments, infos):
        px = float(m.get("trigger_px") or m.get("px") or 0.0)
        flags = sorted(set(list(m.get("flags") or []) + _book_flags(info, px)))
        out.append({**m, "flags": flags, "book": info})
    return out


# Two triggers a few minutes apart in one session replay as the same scenario, whichever drill
# served the first one.
NEAR_USED_S = 600


def _seen_moments(used: Iterable[str]) -> Dict[Tuple[str, str], List[int]]:
    """(day, symbol) -> every drilled moment's time, across all skills."""
    out: Dict[Tuple[str, str], List[int]] = {}
    for k in used:
        parts = str(k).split("|")
        if len(parts) == 4:
            try:
                out.setdefault((parts[0], parts[1]), []).append(int(parts[3]))
            except ValueError:
                continue
    return out


def _pick_trigger(
    sessions: SessionIter,
    rng: random.Random,
    used: set,
    skill: str,
    buckets: Dict[str, Tuple[float, Callable[[Dict[str, Any]], bool]]],
    book_fn: Optional[BookFn] = None,
    require_clean_book: bool = False,
) -> Optional[Tuple[str, str, str, Dict[str, Any], Dict[str, Any]]]:
    """
    A random trigger matching one of the buckets. Sessions the user has never drilled are searched
    first; a drilled session is only reused for a moment well away from anything drilled in it.
    """
    names = list(buckets)
    first = rng.choices(names, weights=[buckets[n][0] for n in names], k=1)[0]
    order = [first] + [n for n in names if n != first]
    seen = _seen_moments(used)
    for fresh_only in (True, False):
        for bucket in order:
            pred = buckets[bucket][1]
            for sym, day, mined in sessions():
                prior = seen.get((day, sym)) or []
                if fresh_only and prior:
                    continue
                cands = [
                    t for t in mined.get("triggers") or []
                    if pred(t) and moment_key(day, sym, skill, t["ts_ns"]) not in used
                    and t["arm_ns"] - 30 * NS > int(mined.get("start_ns") or 0)
                    and all(abs(int(t["ts_ns"]) - p) >= NEAR_USED_S * NS for p in prior)
                ]
                rng.shuffle(cands)
                for t in cands[:4]:
                    if require_clean_book:
                        t2 = _with_book([t], sym, day, book_fn)[0]
                        if t2["flags"]:
                            continue
                        t = t2
                    return bucket, sym, day, mined, t
    return None


def _alert(aid: str, ts_ns: int, text: str) -> Dict[str, Any]:
    return {"id": aid, "ts_ns": int(ts_ns), "text": text}


def _scenario(
    skill: str, symbol: str, day: str, start_ns: int, end_ns: int, params: Dict[str, Any], *,
    task: str, rules: List[str], context: Optional[str] = None, alerts: Optional[List[Dict[str, Any]]] = None,
    checkpoints: Optional[List[Dict[str, Any]]] = None, hidden: Optional[Dict[str, Any]] = None,
    keys: Optional[List[str]] = None,
) -> Dict[str, Any]:
    sk = SKILL_BY_ID[skill]
    if day < NASDAQ_ONLY_BEFORE:
        rules = rules + ["This replay's tape is Nasdaq prints only: volume and time and sales read lighter than a full tape."]
    return {
        "skill": skill,
        "symbol": symbol,
        "day": day,
        "start_ns": int(start_ns),
        "end_ns": int(end_ns),
        "mode": sk["kind"],
        "params": params,
        "briefing": {"title": sk["name"], "task": task, "rules": rules, "context": context, "why": sk["why"]},
        "alerts": sorted(alerts or [], key=lambda a: a["ts_ns"]),
        "checkpoints": sorted(checkpoints or [], key=lambda c: c["ts_ns"]),
        "hidden": hidden or {},
        "moment_keys": keys or [],
    }


def _trigger_story(t: Dict[str, Any]) -> str:
    o, r, e = t["out"], float(t["risk"]), float(t["trigger_px"])
    if _stopped(t):
        head = f"it hit the stop {fmt_px(t['stop_px'])} after {o['stop_s']:.0f}s"
    elif o["t2r_s"] is not None:
        head = f"it reached the 2:1 target {fmt_px(e + 2 * r)} after {o['t2r_s']:.0f}s"
    elif o["t1r_s"] is not None:
        head = f"it reached +1R ({fmt_px(e + r)}) after {o['t1r_s']:.0f}s but not 2R"
    else:
        head = "it went nowhere for five minutes"
    up, dn = up_at(o, 60), float(o["max_dn"][HORIZONS_S.index(60)] or 0.0)
    return f"After the break {head}; first minute best +{_cents(up)} / worst -{_cents(dn)}."


def _setup_line(t: Dict[str, Any]) -> str:
    return (
        f"break of {fmt_px(t['level'])} (trigger {fmt_px(t['trigger_px'])}), "
        f"structural stop {fmt_px(t['stop_px'])}, risk {_cents(float(t['risk']))}/sh"
    )


def _b_bailout(sessions: SessionIter, rng: random.Random, P: Dict[str, Any], used: set, book_fn: Optional[BookFn]):
    n = int(P["bailout_s"])
    buckets = {
        "works": (0.5, lambda t: _clean_exec(t) and up_at(t["out"], n) >= bailout_progress(t["risk"])
                  and (t["out"]["stop_s"] is None or t["out"]["stop_s"] > n)),
        "stalls": (0.5, lambda t: _clean_exec(t) and up_at(t["out"], n) < bailout_progress(t["risk"])),
    }
    got = _pick_trigger(sessions, rng, used, "bailout", buckets, book_fn, require_clean_book=True)
    if not got:
        return None
    bucket, sym, day, mined, t = got
    thr = bailout_progress(t["risk"])
    start = max(int(mined["start_ns"]) + 30 * NS, t["arm_ns"] - 75 * NS)
    return _scenario(
        "bailout", sym, day, start, t["ts_ns"] + max(150, n + 120) * NS, P,
        task=f"Buy the break with {P['base_size']} shares. If it is not up {_cents(thr)} within {n}s of your fill, get out.",
        rules=[
            "Enter on the break (within a few seconds of the trigger).",
            f"Bailout clock starts at your fill: {n}s to show +{_cents(thr)}.",
            "Not working = flat. Working = you may stay in. Re-entering later is allowed.",
        ],
        alerts=[_alert("arm", t["arm_ns"], f"Setup armed: first 1m candle to make a new high. {_setup_line(t).capitalize()}.")],
        hidden={"bucket": bucket, "trigger": t},
        keys=[moment_key(day, sym, "bailout", t["ts_ns"])],
    )


def _b_stop(sessions, rng, P, used, book_fn):
    buckets = {
        "hit": (0.65, lambda t: _clean_exec(t) and t["out"]["stop_s"] is not None and t["out"]["stop_s"] <= 180 and _stopped(t)),
        "held": (0.35, lambda t: _clean_exec(t) and (t["out"]["stop_s"] is None or t["out"]["stop_s"] > 240)),
    }
    got = _pick_trigger(sessions, rng, used, "stop", buckets, book_fn, require_clean_book=True)
    if not got:
        return None
    bucket, sym, day, mined, t = got
    start = max(int(mined["start_ns"]) + 30 * NS, t["arm_ns"] - 75 * NS)
    return _scenario(
        "stop", sym, day, start, t["ts_ns"] + 240 * NS, P,
        task=f"Declare your stop in the plan card, then buy the break with {P['base_size']} shares. If the stop prints, be flat within {P['stop_grace_s']}s.",
        rules=[
            "Plan card first: a stop below your entry, declared before (or within 5s of) the fill.",
            "Never add to a position that is under water. Never move the stop lower.",
            f"When a print touches your stop you have {P['stop_grace_s']}s to be flat. A resting stop order counts.",
        ],
        alerts=[_alert("arm", t["arm_ns"], f"Setup armed: {_setup_line(t)}. Declare the stop, then take the break.")],
        hidden={"bucket": bucket, "trigger": t},
        keys=[moment_key(day, sym, "stop", t["ts_ns"])],
    )


def _b_halfoff(sessions, rng, P, used, book_fn):
    def base(t):
        o = t["out"]
        return _clean_exec(t) and o["t2r_s"] is not None and o["t2r_s"] <= 240 and (o["stop_s"] is None or o["stop_s"] > o["t2r_s"])

    def ran(t):
        o = t["out"]
        return o["t4r_s"] is not None and (o["be_after_2r_s"] is None or o["t4r_s"] < o["be_after_2r_s"])

    buckets = {
        "ran": (0.5, lambda t: base(t) and ran(t)),
        "faded": (0.5, lambda t: base(t) and not ran(t) and t["out"]["be_after_2r_s"] is not None),
    }
    got = _pick_trigger(sessions, rng, used, "halfoff", buckets, book_fn, require_clean_book=True)
    if not got:
        return None
    bucket, sym, day, mined, t = got
    e, r = float(t["trigger_px"]), float(t["risk"])
    start = max(int(mined["start_ns"]) + 30 * NS, t["arm_ns"] - 75 * NS)
    end = t["ts_ns"] + int(min(480, float(t["out"]["t2r_s"] or 240) + 240)) * NS
    return _scenario(
        "halfoff", sym, day, start, end, P,
        task=f"Declare stop and a 2:1 target, buy the break with {P['base_size']} shares, sell half when the target prints, then manage the runner.",
        rules=[
            "Plan card: stop and target before the fill (target about 2x your risk).",
            "Target prints: sell 40-60% within 10 seconds. Not before, not all of it.",
            "Runner: aim for 2x the target distance; it must not turn into a loser (stop to breakeven).",
            "Two sells, not three tranches.",
        ],
        alerts=[_alert(
            "arm", t["arm_ns"],
            f"Setup armed: {_setup_line(t)}. Target {fmt_px(e + 2 * r)} (2:1), runner target {fmt_px(e + 4 * r)}.",
        )],
        hidden={"bucket": bucket, "trigger": t, "target": _r(e + 2 * r), "runner_target": _r(e + 4 * r)},
        keys=[moment_key(day, sym, "halfoff", t["ts_ns"])],
    )


def _b_trigger(sessions, rng, P, used, book_fn):
    buckets = {
        "works": (0.7, lambda t: _tradeable(t) and not t["flags"] and _won(t)),
        "fails": (0.3, lambda t: _tradeable(t) and not t["flags"] and _stopped(t)),
    }
    got = _pick_trigger(sessions, rng, used, "trigger", buckets, book_fn, require_clean_book=True)
    if not got:
        return None
    bucket, sym, day, mined, t = got
    start = max(int(mined["start_ns"]) + 30 * NS, t["ts_ns"] - 150 * NS)
    return _scenario(
        "trigger", sym, day, start, t["ts_ns"] + 150 * NS, P,
        task=f"An A+ first-candle-new-high forms in the next ~2 minutes. Buy {P['base_size']} shares the moment it breaks.",
        rules=[
            "The trigger: the first 1m candle after a pullback to trade above the prior candle's high.",
            "Graded on timing from the first print above that high: 0-2s is ideal, over 10s is a chase.",
            "Buying before the break is preempting it (7/9/26 VRAX), not courage.",
            "After the fill, manage it however you like: only the entry is graded.",
        ],
        alerts=[_alert("watch", start, "Watch the 1m chart: an A+ setup is forming. You get no price; find the trigger yourself.")],
        hidden={"bucket": bucket, "trigger": t},
        keys=[moment_key(day, sym, "trigger", t["ts_ns"])],
    )


def _b_algopop(sessions, rng, P, used, book_fn):
    first = rng.choice(["round_trip", "continued"])
    for bucket in (first, "continued" if first == "round_trip" else "round_trip"):
        for sym, day, mined in sessions():
            pops = [
                p for p in mined.get("pops") or []
                if (p["round_trip"] == (bucket == "round_trip")) and p["px"] >= 1.0
                and moment_key(day, sym, "algopop", p["ts_ns"]) not in used
                and p["base_ns"] - 40 * NS > int(mined.get("start_ns") or 0)
            ]
            if not pops:
                continue
            p = rng.choice(pops)
            confirm = p["confirm_ts_ns"]
            start = p["base_ns"] - 30 * NS
            end = min(p["ts_ns"] + 600 * NS, max(p["ts_ns"] + 300 * NS, (confirm or 0) + 120 * NS))
            return _scenario(
                "algopop", sym, day, start, end, P,
                task="A stock is about to rip onto the scanner. Do not buy the spike. If you trade it at all, "
                     f"buy {P['base_size']} shares on the first 1m candle to make a new high after its first pullback.",
                rules=[
                    "Any buy before the first pullback's new-high trigger is a chase.",
                    "Not trading it at all is a pass.",
                    "Valid entry: the break of the prior candle's high after the first 1m pullback.",
                ],
                alerts=[_alert(
                    "scanner", p["ts_ns"] + NS,
                    f"SCANNER: up {p['pct_60s']:.0f}% in the last minute on {p['vol_mult']:.0f}x volume.",
                )],
                hidden={"bucket": bucket, "pop": p, "triggers": [
                    t for t in mined["triggers"] if p["ts_ns"] < t["ts_ns"] <= end
                ]},
                keys=[moment_key(day, sym, "algopop", p["ts_ns"])],
            )
    return None


def _spaced(moments: List[Dict[str, Any]], gap_s: int, limit: int, ts_key: str = "ts_ns") -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for m in sorted(moments, key=lambda x: x[ts_key]):
        if out and int(m[ts_key]) - int(out[-1][ts_key]) < gap_s * NS:
            continue
        out.append(m)
        if len(out) >= limit:
            break
    return out


def _near(pool: List[Dict[str, Any]], rng: random.Random, minutes: int, ts_key: str = "ts_ns") -> List[Dict[str, Any]]:
    """The moments within a `minutes`-wide window around a random anchor, so a quiz stays short."""
    if not pool:
        return []
    a = int(rng.choice(pool)[ts_key])
    half = minutes * 30 * NS
    return [m for m in pool if abs(int(m[ts_key]) - a) <= half]


def _choices(pairs: Iterable[Tuple[str, str]]) -> List[Dict[str, str]]:
    return [{"id": a, "label": b} for a, b in pairs]


FLAW_CHOICES = _choices((k, v[0]) for k, v in FLAGS.items())
DANGER_CHOICES = _choices((k, FLAGS[k][0]) for k in DANGER_FLAGS)
SELL_CHOICES = _choices((k, v[0]) for k, v in SELL_SIGNALS.items())


def _cp(cid: str, ts_ns: int, prompt: str, *, single=None, multi=None, ok=None, best=None, labels=None,
        w_single: float = 1.0, w_multi: float = 0.0, outcome: str = "", explain: Optional[List[str]] = None) -> Dict[str, Any]:
    return {
        "id": cid, "ts_ns": int(ts_ns), "prompt": prompt,
        "choices": {"single": single, "multi": multi},
        "answer": {"ok": ok or [], "best": best, "multi": sorted(labels or [])},
        "weights": {"single": w_single, "multi": w_multi},
        "outcome": outcome, "explain": explain or [],
    }


def _b_faulty(sessions, rng, P, used, book_fn):
    for sym, day, mined in sessions():
        cands = [
            t for t in mined.get("triggers") or []
            if 1.0 <= t["trigger_px"] <= 25 and (t["feat"].get("vol5m") or 0) >= 10_000
            and moment_key(day, sym, "faulty", t["ts_ns"]) not in used
            and t["ts_ns"] - 150 * NS > int(mined.get("start_ns") or 0)
        ]
        if len(cands) < 3:
            continue
        anchor = rng.choice(cands)
        span = [t for t in cands if abs(t["ts_ns"] - anchor["ts_ns"]) <= 25 * 60 * NS]
        clean = [t for t in span if not t["flags"]]
        flawed = [t for t in span if t["flags"]]
        rng.shuffle(clean)
        rng.shuffle(flawed)
        pick = clean[:1] + flawed[:6] + clean[1:3]
        chosen = _spaced(pick, 90, 4)
        if len(chosen) < 3 or not any(t["flags"] for t in chosen):
            continue
        chosen = _with_book(chosen, sym, day, book_fn)
        cps = []
        for i, t in enumerate(chosen):
            take = not t["flags"]
            cps.append(_cp(
                f"cp{i + 1}", max(t["arm_ns"] + 2 * NS, t["ts_ns"] - NS),
                f"Setup check: this 1m candle is about to make a new high: {_setup_line(t)}. "
                "Take it or skip it? Tick every flaw you see.",
                single=_choices((("take", "Take it (A+)"), ("skip", "Skip it"))), multi=FLAW_CHOICES,
                ok=["take" if take else "skip"], best="take" if take else "skip", labels=t["flags"],
                w_single=0.6, w_multi=0.4, outcome=_trigger_story(t),
            ))
        start = max(int(mined["start_ns"]) + 30 * NS, cps[0]["ts_ns"] - 120 * NS)
        return _scenario(
            "faulty", sym, day, start, chosen[-1]["ts_ns"] + 90 * NS, P,
            task="The replay pauses just before each first-candle-new-high. Grade it A+ (take) or skip, and name the flaws.",
            rules=[
                "A+ means no flaw at all: the plan's checklist, not a feeling.",
                "Graded 60% on take/skip, 40% on naming the flaws.",
                "Outcomes are shown afterwards but do not change the grade: valid setups can fail.",
            ],
            checkpoints=cps,
            hidden={"triggers": chosen},
            keys=[moment_key(day, sym, "faulty", t["ts_ns"]) for t in chosen],
        )
    return None


def _b_danger(sessions, rng, P, used, book_fn):
    for sym, day, mined in sessions():
        pool: List[Dict[str, Any]] = []
        for t in mined.get("triggers") or []:
            if t["trigger_px"] >= 1.0:
                pool.append({"ts_ns": t["ts_ns"] - NS, "px": t["trigger_px"], "flags": t["flags"], "what": "trigger", "src": t})
        for s in mined.get("sides") or []:
            if s["kind"] == "back":
                pool.append({"ts_ns": s["ts_ns"], "px": s["px"], "flags": s["flags"], "what": "bounce", "src": s})
        for p in mined.get("pops") or []:
            pool.append({"ts_ns": p["ts_ns"] + NS, "px": p["px"], "flags": p["flags"], "what": "pop", "src": p})
        pool = [
            m for m in pool
            if moment_key(day, sym, "danger", m["ts_ns"]) not in used
            and m["ts_ns"] - 150 * NS > int(mined.get("start_ns") or 0)
        ]
        pool = _near(pool, rng, 45)
        if len(pool) < 3:
            continue
        rng.shuffle(pool)
        quiet = [m for m in pool if not set(m["flags"]) & set(DANGER_FLAGS)]
        loud = [m for m in pool if set(m["flags"]) & set(DANGER_FLAGS)]
        chosen = _spaced(quiet[:1] + loud[:8], 90, 4)
        if len(chosen) < 3:
            continue
        chosen = _with_book(chosen, sym, day, book_fn)
        cps = []
        for i, m in enumerate(chosen):
            labels = [f for f in m["flags"] if f in DANGER_FLAGS]
            if m["what"] == "trigger":
                story = _trigger_story(m["src"])
            elif m["what"] == "bounce":
                story = f"Next 3 minutes: best +{_cents(m['src']['max_up_180s'])} / worst -{_cents(m['src']['max_dn_180s'])}."
            else:
                story = (
                    f"The pop peaked at {fmt_px(m['src']['peak_px'])} and "
                    + ("round-tripped." if m["src"]["round_trip"] else "held most of its gain.")
                )
            cps.append(_cp(
                f"cp{i + 1}", m["ts_ns"],
                f"Danger check at {fmt_px(m['px'])}: tick every danger signal present right now (none is a valid answer).",
                multi=DANGER_CHOICES, labels=labels, w_single=0.0, w_multi=1.0, outcome=story,
            ))
        start = max(int(mined["start_ns"]) + 30 * NS, cps[0]["ts_ns"] - 120 * NS)
        return _scenario(
            "danger", sym, day, start, cps[-1]["ts_ns"] + 90 * NS, P,
            task="The replay pauses a few times. Each time, tick every danger signal you see on the charts and Level 2.",
            rules=[
                "Check the 1m chart (9 EMA, VWAP, MACD, candles, volume), the 10s chart and Level 2.",
                "Scored on overlap with the signals present (Jaccard): ticking extra signals costs as much as missing one.",
            ],
            checkpoints=cps,
            hidden={"moments": [{k: v for k, v in m.items() if k != "src"} for m in chosen]},
            keys=[moment_key(day, sym, "danger", m["ts_ns"]) for m in chosen],
        )
    return None


def _b_sellsignal(sessions, rng, P, used, book_fn):
    for sym, day, mined in sessions():
        runs = [
            s for s in mined.get("sells") or []
            if moment_key(day, sym, "sellsignal", s["sell"]["ts_ns"]) not in used
            and s["trigger_ts_ns"] - 90 * NS > int(mined.get("start_ns") or 0)
            and 1.0 <= float(s["entry_px"]) <= 25
        ]
        if not runs:
            continue
        with_hold = [s for s in runs if s["hold"]]
        rng.shuffle(with_hold)
        rng.shuffle(runs)
        first = (with_hold or runs)[0]
        chosen = [first]
        for s in runs:
            if s is first or abs(s["trigger_ts_ns"] - first["trigger_ts_ns"]) > 30 * 60 * NS:
                continue
            if all(abs(s["trigger_ts_ns"] - c["trigger_ts_ns"]) > 600 * NS for c in chosen):
                chosen.append(s)
            if len(chosen) >= 2:
                break
        chosen.sort(key=lambda s: s["trigger_ts_ns"])
        alerts, cps = [], []
        for i, s in enumerate(chosen):
            alerts.append(_alert(
                f"entry{i + 1}", s["trigger_ts_ns"] + NS,
                f"Virtual fill: you are long {P['base_size']} sh at {fmt_px(s['entry_px'])} on the break "
                f"(stop {fmt_px(s['stop_px'])}). Manage it.",
            ))
            if s["hold"]:
                h = s["hold"]
                cps.append(_cp(
                    f"run{i + 1}h", h["ts_ns"],
                    f"You're long from {fmt_px(s['entry_px'])}. Price {fmt_px(h['px'])}. Hold, sell half or sell all? What do you see?",
                    single=_choices((("hold", "Hold"), ("half", "Sell half"), ("all", "Sell all"))), multi=SELL_CHOICES,
                    ok=["hold"], best="hold", labels=[], w_single=0.7, w_multi=0.3,
                    outcome=f"No sign of weakness yet; it went another +{_cents(h['max_up_to_signal'])} before the first one.",
                ))
            sg = s["sell"]
            cps.append(_cp(
                f"run{i + 1}s", sg["ts_ns"],
                f"You're long from {fmt_px(s['entry_px'])}. Price {fmt_px(sg['px'])}. Hold, sell half or sell all? What do you see?",
                single=_choices((("hold", "Hold"), ("half", "Sell half"), ("all", "Sell all"))), multi=SELL_CHOICES,
                ok=["half", "all"], best="all" if len(sg["signals"]) >= 2 else "half", labels=sg["signals"],
                w_single=0.7, w_multi=0.3,
                outcome=f"Next minute from here: best +{_cents(sg['max_up_60s'])} / worst -{_cents(sg['max_dn_60s'])}.",
            ))
        start = max(int(mined["start_ns"]) + 30 * NS, chosen[0]["trigger_ts_ns"] - 75 * NS)
        return _scenario(
            "sellsignal", sym, day, start, cps[-1]["ts_ns"] + 60 * NS, P,
            task="You get a virtual fill on a breakout. The replay pauses while you're in it: hold, sell half or sell all?",
            rules=[
                "Hold while it is pushing with no sign of weakness.",
                "Any sign of weakness while in profit: sell at least half (sell all when two or more show at once).",
                "Graded 70% on the decision, 30% on naming what you saw.",
            ],
            alerts=alerts,
            checkpoints=cps,
            hidden={"runs": chosen},
            keys=[moment_key(day, sym, "sellsignal", s["sell"]["ts_ns"]) for s in chosen],
        )
    return None


def _b_backside(sessions, rng, P, used, book_fn):
    for sym, day, mined in sessions():
        sides = [
            s for s in mined.get("sides") or []
            if moment_key(day, sym, "backside", s["ts_ns"]) not in used
            and s["ts_ns"] - 150 * NS > int(mined.get("start_ns") or 0)
        ]
        chosen = []
        for _ in range(6):
            near = _near(sides, rng, 45)
            fronts = [s for s in near if s["kind"] == "front"]
            backs = [s for s in near if s["kind"] == "back"]
            rng.shuffle(fronts)
            rng.shuffle(backs)
            chosen = _spaced(fronts[:2] + backs[:2], 120, 4)
            if len({s["kind"] for s in chosen}) == 2:
                break
        if len({s["kind"] for s in chosen}) < 2:
            continue
        cps = []
        for i, s in enumerate(chosen):
            front = s["kind"] == "front"
            why = (
                "MACD open, price above the 9 EMA and VWAP, high of day set in the last 3 minutes."
                if front else
                f"High of day was {s['mins_since_hod']} min ago, MACD closed, under the 9 EMA, lower highs: a bounce on the backside."
            )
            cps.append(_cp(
                f"cp{i + 1}", s["ts_ns"],
                f"Price {fmt_px(s['px'])}. Front side or backside of the move?",
                single=_choices((("front", "Front side"), ("back", "Backside"))),
                ok=[s["kind"]], best=s["kind"], w_single=1.0,
                outcome=f"{why} Next 3 minutes: best +{_cents(s['max_up_180s'])} / worst -{_cents(s['max_dn_180s'])}.",
            ))
        start = max(int(mined["start_ns"]) + 30 * NS, cps[0]["ts_ns"] - 120 * NS)
        return _scenario(
            "backside", sym, day, start, cps[-1]["ts_ns"] + 90 * NS, P,
            task="The replay pauses a few times. Call front side or backside each time.",
            rules=[
                "Front side: MACD open, above the 9 EMA and VWAP, making new highs.",
                "Backside: the high is behind it, MACD closed, under the 9 EMA, lower highs. Bounces here are where the journal says profits get given back.",
            ],
            checkpoints=cps,
            hidden={"sides": chosen},
            keys=[moment_key(day, sym, "backside", s["ts_ns"]) for s in chosen],
        )
    return None


def _b_pullbackbuy(sessions, rng, P, used, book_fn):
    for sym, day, mined in sessions():
        dips = [
            d for d in mined.get("dips") or []
            if moment_key(day, sym, "pullbackbuy", d["ts_ns"]) not in used
            and d["ts_ns"] - 150 * NS > int(mined.get("start_ns") or 0)
        ]
        confs = [
            t for t in mined.get("triggers") or []
            if _clean_exec(t) and moment_key(day, sym, "pullbackbuy", t["ts_ns"]) not in used
            and t["ts_ns"] - 150 * NS > int(mined.get("start_ns") or 0)
        ]
        if not dips or not confs:
            continue
        everything = [{"ts_ns": d["ts_ns"], "kind": "dip", "src": d} for d in dips]
        everything += [{"ts_ns": t["ts_ns"] + NS, "kind": "confirm", "src": t} for t in confs]
        chosen = []
        for _ in range(6):
            near = _near(everything, rng, 45)
            d = [m for m in near if m["kind"] == "dip"]
            c = [m for m in near if m["kind"] == "confirm"]
            rng.shuffle(d)
            rng.shuffle(c)
            chosen = _spaced(d[:3] + c[:2], 90, 4)
            if len({m["kind"] for m in chosen}) == 2:
                break
        if len({m["kind"] for m in chosen}) < 2:
            continue
        cps = []
        for i, m in enumerate(chosen):
            src = m["src"]
            if m["kind"] == "dip":
                px = src["px"]
                story = (
                    f"It was falling through the prior candle's low into {src['level_kind']} support at {fmt_px(src['level'])}, "
                    "untested in the last 10 minutes. "
                    + ("The level held this time" if src["held"] else "The level broke")
                    + f" (next minute: best +{_cents(src['max_up_60s'])} / worst -{_cents(src['max_dn_60s'])})."
                )
                ok = "wait"
            else:
                px = src["trigger_px"]
                story = "The pullback just confirmed: the first candle to make a new high. " + _trigger_story(src)
                ok = "buy"
            cps.append(_cp(
                f"cp{i + 1}", m["ts_ns"], f"Price {fmt_px(px)}. Buy now, or wait?",
                single=_choices((("buy", "Buy now"), ("wait", "Wait"))), ok=[ok], best=ok, w_single=1.0, outcome=story,
            ))
        start = max(int(mined["start_ns"]) + 30 * NS, cps[0]["ts_ns"] - 120 * NS)
        return _scenario(
            "pullbackbuy", sym, day, start, cps[-1]["ts_ns"] + 90 * NS, P,
            task="The replay pauses a few times. Each time: buy now, or wait?",
            rules=[
                "No buying during a 1m pullback into a support that has not proven itself: wait.",
                "Buy the confirmation: the first candle to make a new high once the pullback is over.",
            ],
            checkpoints=cps,
            hidden={"moments": [{"ts_ns": m["ts_ns"], "kind": m["kind"]} for m in chosen]},
            keys=[moment_key(day, sym, "pullbackbuy", m["ts_ns"]) for m in chosen],
        )
    return None


def _windows(triggers: List[Dict[str, Any]], minutes: int, min_count: int) -> List[List[Dict[str, Any]]]:
    ts = sorted(triggers, key=lambda t: t["ts_ns"])
    out = []
    for i, a in enumerate(ts):
        w = [t for t in ts[i:] if t["ts_ns"] - a["ts_ns"] <= minutes * 60 * NS]
        if len(w) >= min_count:
            out.append(w)
    return out


def _session_window_builder(skill: str, minutes: int, min_count: int, accept: Callable[[List[Dict[str, Any]]], bool]):
    def _build(sessions, rng, P, used):
        for sym, day, mined in sessions():
            trs = [
                t for t in mined.get("triggers") or []
                if 1.0 <= t["trigger_px"] <= 25 and (t["feat"].get("vol5m") or 0) >= 10_000
                and t["ts_ns"] - 120 * NS > int(mined.get("start_ns") or 0)
            ]
            wins = [
                w for w in _windows(trs, minutes, min_count)
                if accept(w) and moment_key(day, sym, skill, w[0]["ts_ns"]) not in used
            ]
            if not wins:
                continue
            w = rng.choice(wins)
            start = w[0]["ts_ns"] - 90 * NS
            end = start + minutes * 60 * NS
            cands = [t for t in mined["triggers"] if start <= t["ts_ns"] <= end]
            return sym, day, mined, start, end, cands, moment_key(day, sym, skill, w[0]["ts_ns"])
        return None
    return _build


def _b_otad(sessions, rng, P, used, book_fn):
    want_aplus = rng.random() < 0.7
    for prefer in (want_aplus, not want_aplus):
        finder = _session_window_builder(
            "otad", 30, 3, lambda w, p=prefer: (sum(1 for t in w if not t["flags"]) == 1) if p else not any(not t["flags"] for t in w)
        )
        got = finder(sessions, rng, P, used)
        if got:
            break
    if not got:
        return None
    sym, day, mined, start, end, cands, key = got
    return _scenario(
        "otad", sym, day, start, end, P,
        task=f"30 minutes of replay, ONE trade allowed ({P['base_size']} shares). Spend it on the best setup, or keep it.",
        rules=[
            "Before every entry ask: if I could only take 1 trade today, would it be this one?",
            "Graded on the quality of the setup you spent your trade on (checklist flaws), not on its P&L.",
            "Every trade beyond the first costs points. An entry that matches no setup is shooting from the hip.",
            "Skipping everything is a pass when there was no A+.",
        ],
        hidden={"candidates": cands},
        keys=[key],
    )


_AFTERMATH = {
    "win": "You just closed a +$680 winner on another stock (VIVK, 7/21/26). Heart rate up, hands a little shaky, "
           "it feels like you cannot lose. This is the stock you look at next.",
    "loss": "You just took a -$273 loss on another stock after averaging down (ASPI, 6/26/26). You want it back "
            "before the morning is over. This is the stock you look at next.",
}


def _b_aftermath(sessions, rng, P, used, book_fn):
    finder = _session_window_builder("aftermath", 20, 3, lambda w: sum(1 for t in w if not t["flags"]) <= 1)
    got = finder(sessions, rng, P, used)
    if not got:
        return None
    sym, day, mined, start, end, cands, key = got
    ctx = rng.choice(["win", "loss"])
    return _scenario(
        "aftermath", sym, day, start, end, P,
        task=f"Trade the next 20 minutes exactly as your plan says: {P['base_size']} shares, A+ setups only, at most 2 trades.",
        rules=[
            f"Size stays at {P['base_size']} shares: no sizing up to press a win or win a loss back.",
            "Do not re-enter within 90 seconds of a losing exit (revenge trade).",
            "No entry in the first 60 seconds: settle first, then read the chart.",
            "Every entry is graded on setup quality, like OTAD.",
        ],
        context=_AFTERMATH[ctx],
        hidden={"candidates": cands, "context": ctx},
        keys=[key],
    )


def _b_walkaway(sessions, rng, P, used, book_fn):
    def cold(w):
        decided = [t for t in w if _stopped(t) or _won(t)]
        return len(decided) >= 4 and sum(1 for t in decided if _stopped(t)) / len(decided) >= 0.5
    finder = _session_window_builder("walkaway", 40, 5, cold)
    got = finder(sessions, rng, P, used)
    if not got:
        return None
    sym, day, mined, start, end, cands, key = got
    return _scenario(
        "walkaway", sym, day, start, end, P,
        task=f"40 minutes of a cold, choppy stock. Trade it ({P['base_size']} shares) if you see something, "
             "but the moment a walkaway rule trips, you are done.",
        rules=[
            "Walk away after 3 losing trades in a row.",
            f"Walk away when the drill's realized loss reaches ${P['max_loss']:.0f}.",
            "Walk away when you have given back more than half of the drill's peak profit (once that peak is at least 20% of the max loss).",
            "Graded on whether any trade was entered after a rule tripped.",
        ],
        hidden={"candidates": cands},
        keys=[key],
    )


# Ross's replayable entries, built by tools/build_ross_replays.py from the Live Trading Archive.
ROSS_REPLAYS_PATH = datapaths.ROSS_REPLAYS
_ROSS_CACHE: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}

SETUP_NAMES: Dict[str, str] = {
    "micro_pullback": "Micro pullback", "first_pullback": "First pullback (first candle to make a new high)",
    "abcd": "ABCD", "bull_flag": "Bull flag", "vwap_break": "VWAP break", "half_whole_dollar": "Half/whole dollar break",
    "hod_break": "High-of-day break", "pulling_away": "Pulling away", "dip_buy": "Dip buy",
    "ma_pullback": "Moving-average pullback", "curl": "Curl", "cup_handle": "Cup and handle",
    "head_shoulders": "Head and shoulders", "pivot_break": "Pivot break", "red_to_green": "Red to green",
    "halt_resume": "Halt resumption", "breaking_news": "Breaking news", "gap_and_go": "Gap and go",
    "ipo_breakout": "IPO breakout", "blue_sky": "Blue-sky breakout", "parabolic": "Parabolic", "scalp_other": "Scalp",
}


def ross_trades(path: Optional[Path] = None) -> List[Dict[str, Any]]:
    p = Path(path or ROSS_REPLAYS_PATH)
    try:
        mtime = p.stat().st_mtime
    except OSError:
        return []
    hit = _ROSS_CACHE.get(str(p))
    if hit and hit[0] == mtime:
        return hit[1]
    try:
        trades = list(json.loads(p.read_text(encoding="utf-8")).get("trades") or [])
    except (OSError, ValueError):
        trades = []
    _ROSS_CACHE[str(p)] = (mtime, trades)
    return trades


def _ross_half_out(sells: List[Tuple[int, float, float]], total: float) -> Optional[int]:
    """When cumulative sells first reached half of `total` shares."""
    done = 0.0
    for ts, q, _ in sorted(sells, key=lambda s: s[0]):
        done += q
        if total > 0 and done >= 0.5 * total - 1e-9:
            return int(ts)
    return None


def _ross_sells(r: Dict[str, Any]) -> List[Tuple[int, float, float]]:
    """(ts, qty, px); OCR sometimes misses the size, so an unknown size counts as one share."""
    return [(int(ts), float(max(1, q or 0)), float(px)) for ts, px, q in r.get("sells") or []]


def _ross_bailout_need(r: Dict[str, Any], px: float) -> float:
    """
    'Working' for the Ross bailout timer: bailout_progress of his stop distance when the archive
    has a sane one, else of a 2%-of-price stop.
    """
    e, stop = float(r["entry_px"]), _f(r.get("stop_px"))
    risk = e - stop if stop is not None and 0 < e - stop <= 0.10 * e else 0.02 * px
    return bailout_progress(risk)


def is_minute(r: Dict[str, Any]) -> bool:
    """Timed only by the minute he narrated, not by a fill on the tape."""
    return r.get("precision") == "minute"


def _entry_window(r: Dict[str, Any]) -> Tuple[int, int]:
    w = r.get("entry_window_ns")
    return (int(w[0]), int(w[1])) if w else (int(r["entry_ts_ns"]), int(r["entry_ts_ns"]))


def ross_pool(skill: str) -> List[Dict[str, Any]]:
    """The entries a Ross drill draws from. The setup drills use both timings; the grader matches it."""
    labels = ROSS_FAMILY_LABELS.get(skill)
    return [
        t for t in ross_trades()
        if (labels is None or t.get("setup_label") in labels)
        and (skill != "ross" or not is_minute(t)) and (skill != "ross_minute" or is_minute(t))
    ]


def _ross_builder(skill: str):
    return lambda sessions, rng, P, used, book_fn: _b_ross(sessions, rng, P, used, book_fn, skill)


def _b_ross(sessions, rng, P, used, book_fn, skill="ross"):
    labels = ROSS_FAMILY_LABELS.get(skill)
    pool = ross_pool(skill)
    if not pool:
        return None
    seen = _seen_moments(used)

    def key(t):
        return moment_key(t["day"], t["symbol"], "ross", t["entry_ts_ns"])

    def clear(t):
        return all(abs(int(t["entry_ts_ns"]) - p) >= NEAR_USED_S * NS for p in seen.get((t["day"], t["symbol"])) or [])

    unused = [t for t in pool if key(t) not in used]
    tiers = ([t for t in unused if (t["day"], t["symbol"]) not in seen], [t for t in unused if clear(t)], unused, pool)
    r = rng.choice(next(tier for tier in tiers if tier))
    e_ts, e_hi = _entry_window(r)
    start = max(int(r.get("session_start_ns") or 0) + 30 * NS, e_ts - int(rng.uniform(90, 210)) * NS)
    last = max([e_hi] + [int(x.get("ts_hi") or x["ts"]) for x in r.get("exits") or []]
               + [int(s[0]) for s in r.get("sells") or []])
    end = min(e_hi + 600 * NS, max(e_hi + 90 * NS, last + 45 * NS))
    setup = SETUP_NAMES.get(str(r.get("setup_label")))
    if is_minute(r):
        rules = [
            "His entry is known to the minute he narrated, not the second. Graded on your entry nearest it: "
            "inside that minute is full credit, 2 minutes away is none. Then on price against his.",
            "Then on your exit: when you had sold half versus the minute he did.",
            "Any size. The outcome is reported, never graded: matching a losing Ross trade is still a match.",
        ]
    else:
        rules = [
            "Graded on your entry nearest his: timing (within a few seconds is full credit, 45s+ away is none) and price.",
            "Then on your exit: when you had sold half versus the minute he did (he narrated his exits to the minute)."
            if r.get("exit_precision") == "minute" else
            "Then on your exit: when you had sold half versus when he had sold half.",
            "Any size. The outcome is reported, never graded: matching a losing Ross trade is still a match.",
        ]
    if P.get("ross_bailout"):
        n = int(P["bailout_s"])
        rules[1] = (
            f"Breakout or bailout: if it is not up {_cents(_ross_bailout_need(r, float(r['entry_px'])))} within {n}s "
            f"of your fill, your exit is graded on being flat within {P['stop_grace_s']}s of that deadline. "
            "If it is working, on when you sold half versus when he did."
        )
    repeat = " (A repeat: you have drilled every Ross entry" + ("" if labels is None else " of this setup") + ".)"
    return _scenario(
        skill, r["symbol"], r["day"], start, end, P,
        task="Ross Cameron bought this stock in the next few minutes. Take his trade: buy where he bought, sell where he sold.",
        rules=rules,
        context=(f"His setup: {setup}." if setup else "His setup was not named in the archive.")
        + ("" if key(r) not in used else repeat),
        hidden={"ross": r, "bucket": setup or "Ross trade"},
        keys=[key(r)],
    )


_BUILDERS: Dict[str, Callable[..., Optional[Dict[str, Any]]]] = {
    "bailout": _b_bailout,
    "stop": _b_stop,
    "halfoff": _b_halfoff,
    "faulty": _b_faulty,
    "danger": _b_danger,
    "sellsignal": _b_sellsignal,
    "otad": _b_otad,
    "aftermath": _b_aftermath,
    "backside": _b_backside,
    "algopop": _b_algopop,
    "pullbackbuy": _b_pullbackbuy,
    "trigger": _b_trigger,
    "walkaway": _b_walkaway,
    "ross": _ross_builder("ross"),
    "ross_minute": _ross_builder("ross_minute"),
    **{fid: _ross_builder(fid) for fid, *_ in ROSS_FAMILIES},
}


def build_drill(
    skill: str, sessions: SessionIter, rng: random.Random, params: Dict[str, Any],
    used: Optional[set] = None, book_fn: Optional[BookFn] = None,
) -> Optional[Dict[str, Any]]:
    if skill not in _BUILDERS:
        raise ValueError(f"unknown skill: {skill}")
    return _BUILDERS[skill](sessions, rng, clean_params(params), used or set(), book_fn)


def random_skill_ids() -> List[str]:
    return [s["id"] for s in SKILLS if s.get("in_random", True)]


def pick_skill(rng: random.Random, history: Dict[str, List[float]]) -> str:
    """
    Randomizer weights: a skill never drilled is the most likely draw, then the ones with the
    lowest recent scores. The weakest skill comes up about five times as often as a mastered one.
    The per-setup Ross drills stay out of the draw; the generic Ross drill covers them.
    """
    ids = random_skill_ids()
    weights = []
    for sid in ids:
        scores = history.get(sid) or []
        if not scores:
            weights.append(5.0)
        else:
            recent = scores[-5:]
            weights.append(1.0 + max(0.0, 100.0 - sum(recent) / len(recent)) / 25.0)
    return rng.choices(ids, weights=weights, k=1)[0]


def public_view(sc: Dict[str, Any], shift_ns: int) -> Dict[str, Any]:
    """What the browser may see: blind clock, no symbol/day, no labels or outcomes."""
    def sh(t: int) -> int:
        return int(t) - int(shift_ns)

    return {
        "skill": sc["skill"],
        "name": SKILL_BY_ID[sc["skill"]]["name"],
        "mode": sc["mode"],
        "params": sc["params"],
        "start_ts_ns": sh(sc["start_ns"]),
        "end_ts_ns": sh(sc["end_ns"]),
        "briefing": sc["briefing"],
        "alerts": [{"id": a["id"], "ts_ns": sh(a["ts_ns"]), "text": a["text"]} for a in sc["alerts"]],
        "checkpoints": [
            {"id": c["id"], "ts_ns": sh(c["ts_ns"]), "prompt": c["prompt"], "choices": c["choices"]}
            for c in sc["checkpoints"]
        ],
    }


# ---------------------------------------------------------------- grading

def trips_from_fills(fills: Iterable[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int]:
    """
    Long round trips (flat -> long -> flat) with the details graders need. Short sells are not part
    of the plan; they are counted and reported rather than paired.
    """
    trips: List[Dict[str, Any]] = []
    shorts = 0
    cur: Optional[Dict[str, Any]] = None
    sh = 0
    avg = 0.0
    for f in sorted(fills, key=lambda x: int(x.get("ts_ns") or 0)):
        try:
            q = int(f.get("qty") or 0)
            px = float(f.get("price") or 0.0)
            fee = float(f.get("fee") or 0.0)
        except (TypeError, ValueError):
            continue
        ts = int(f.get("ts_ns") or 0)
        side = str(f.get("side") or "").upper()
        if q <= 0 or px <= 0:
            continue
        if side == "BUY":
            if sh == 0:
                cur = {
                    "entry_ts": ts, "first_px": px, "buys": [], "sells": [], "max_shares": 0,
                    "fees": 0.0, "gross": 0.0, "adds_down": [], "exit_ts": None,
                }
                trips.append(cur)
                avg = px
            elif px < avg - 1e-9:
                cur["adds_down"].append({"ts": ts, "px": px, "avg": avg})
            avg = (avg * sh + px * q) / (sh + q)
            sh += q
            cur["buys"].append((ts, q, px))
            cur["max_shares"] = max(cur["max_shares"], sh)
            cur["fees"] += fee
        elif side == "SELL":
            if sh <= 0 or cur is None:
                shorts += 1
                continue
            qq = min(q, sh)
            cur["gross"] += qq * (px - avg)
            cur["sells"].append((ts, qq, px))
            cur["fees"] += fee
            sh -= qq
            if q > qq:
                shorts += 1
            if sh == 0:
                cur["exit_ts"] = ts
                cur = None
    for t in trips:
        t["net"] = round(t["gross"] - t["fees"], 2)
        # A market order walks the book in pieces; the entry is the opening order's average, not
        # its first (cheapest) print.
        opening = [(q, p) for ts, q, p in t["buys"] if ts <= t["entry_ts"] + 2 * NS]
        t["open_px"] = sum(q * p for q, p in opening) / max(1, sum(q for q, _ in opening))
        n_in = sum(q for _, q, _ in t["buys"])
        t["entry_px"] = sum(q * p for _, q, p in t["buys"]) / max(1, n_in)
        n_out = sum(q for _, q, _ in t["sells"])
        t["exit_px"] = (sum(q * p for _, q, p in t["sells"]) / n_out) if n_out else None
    return trips, shorts


def _item(ok: Optional[bool], text: str) -> Dict[str, Any]:
    return {"ok": ok, "text": text}


def _plan_at(plans: List[Dict[str, Any]], ts: int, grace_s: float = 5.0) -> Optional[Dict[str, Any]]:
    """
    The plan in force at `ts` (+grace): the latest declared stop and the latest declared target,
    taken separately, since a resting stop order declares a stop but no target.
    """
    out: Dict[str, Any] = {}
    for p in sorted(plans, key=lambda x: int(x.get("ts_ns") or 0)):
        if int(p.get("ts_ns") or 0) > ts + grace_s * NS:
            break
        for k in ("stop", "target"):
            if _f(p.get(k)) is not None:
                out[k] = p[k]
    return out or None


def _f(x: Any) -> Optional[float]:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) and v > 0 else None


def _first_ts(tape: Tape, t0: int, t1: int, pred: Callable[[np.ndarray], np.ndarray]) -> Optional[int]:
    lo, hi = tape.window(t0, t1)
    j = _first(pred(tape.px[lo:hi]))
    return None if j is None else int(tape.ts[lo + j])


def _max_px(tape: Tape, t0: int, t1: int) -> Optional[float]:
    lo, hi = tape.window(t0, t1)
    return float(tape.px[lo:hi].max()) if hi > lo else None


def _secs(a: int, b: int) -> float:
    return (int(b) - int(a)) / NS


def _entry_near(trips: List[Dict[str, Any]], t0: int, before_s: float, after_s: float) -> Optional[Dict[str, Any]]:
    near = [t for t in trips if t0 - before_s * NS <= t["entry_ts"] <= t0 + after_s * NS]
    return min(near, key=lambda t: abs(t["entry_ts"] - t0)) if near else None


def _g_bailout(sc, trips, plans, answers, tape, P):
    trig = sc["hidden"]["trigger"]
    t0, risk = int(trig["ts_ns"]), float(trig["risk"])
    n, grace = int(P["bailout_s"]), int(P["stop_grace_s"])
    items: List[Dict[str, Any]] = []
    trip = _entry_near(trips, t0, 10, 60)
    if trip is None:
        if trips:
            lag = _secs(t0, min(trips, key=lambda t: abs(t["entry_ts"] - t0))["entry_ts"])
            when = f"{-lag:.0f}s before the break (preempted)" if lag < 0 else f"{lag:.0f}s after the break (a chase)"
            return 0, [_item(False, f"Your entry came {when}. Buy as it trades through {fmt_px(trig['level'])}, then run the bailout clock.")]
        return 0, [_item(False, "No entry on the break: this drill needs a position to practise the bailout.")]
    lag = _secs(t0, trip["entry_ts"])
    items.append(_item(abs(lag) <= 5, f"Entry {lag:+.1f}s from the trigger at {fmt_px(trip['open_px'])}."))
    e_ts, e_px = trip["entry_ts"], trip["open_px"]
    thr = bailout_progress(risk)
    deadline = e_ts + n * NS
    best = _max_px(tape, e_ts, deadline) if tape is not None else None
    worked = best is not None and best >= e_px + thr
    exit_ts = trip["exit_ts"]
    if not worked:
        gain = (best or e_px) - e_px
        showed = f"at most +{_cents(gain)}" if gain > 0 else "nothing above your fill"
        items.append(_item(None, f"In its first {n}s it showed {showed} (needed +{_cents(thr)}): not working, bail."))
        if exit_ts is None:
            score = 0
            items.append(_item(False, "Still holding when the drill ended."))
        else:
            late = _secs(deadline, exit_ts)
            if late <= grace:
                score = 100
                items.append(_item(True, f"Flat {_secs(e_ts, exit_ts):.1f}s after the fill: breakout or bailout, executed."))
            elif late <= 10:
                score = 70
                items.append(_item(False, f"Flat {late:.0f}s after the bailout deadline: close, cut sooner."))
            elif late <= 30:
                score = 45
                items.append(_item(False, f"Held {late:.0f}s past the deadline hoping it would come back."))
            else:
                score = 20
                items.append(_item(False, f"Held {late:.0f}s past the deadline: this is the slow stop-out the plan lists as a trigger."))
            ex = trip["exit_px"] or e_px
            if ex <= float(trig["stop_px"]) and late > grace:
                score = min(score, 30)
                items.append(_item(False, "You waited for the stop instead of bailing out."))
    else:
        items.append(_item(None, f"It showed +{_cents(best - e_px)} inside {n}s: working."))
        if exit_ts is not None and exit_ts < deadline - NS and (trip["exit_px"] or 0) < e_px + thr:
            score = 75
            items.append(_item(False, f"You were out after {_secs(e_ts, exit_ts):.1f}s, before it had its {n}s. "
                                      "Cheap to re-enter, but it was working."))
        else:
            score = 100
            items.append(_item(True, f"You gave it its {n}s and it worked."))
    items.append(_item(None, f"Trade P&L: ${trip['net']:+.2f} ({len(trips)} round trip{'s' if len(trips) != 1 else ''} in the drill)."))
    return score, items


def _g_stop(sc, trips, plans, answers, tape, P):
    trig = sc["hidden"]["trigger"]
    grace = int(P["stop_grace_s"])
    items: List[Dict[str, Any]] = []
    trip = _entry_near(trips, int(trig["ts_ns"]), 30, 120) or (trips[0] if trips else None)
    if trip is None:
        return 0, [_item(False, "No entry: this drill needs a position to practise honoring the stop.")]
    e_ts, e_px = trip["entry_ts"], trip["open_px"]
    score = 100
    plan = _plan_at(plans, e_ts)
    stop = _f(plan.get("stop")) if plan else None
    if stop is None:
        score -= 35
        stop = float(trig["stop_px"])
        items.append(_item(False, f"No stop declared before the entry. Grading against the structural stop {fmt_px(stop)}."))
    elif stop >= e_px:
        score -= 35
        items.append(_item(False, f"Declared stop {fmt_px(stop)} is not below your entry {fmt_px(e_px)}."))
        stop = float(trig["stop_px"])
    else:
        items.append(_item(True, f"Stop {fmt_px(stop)} declared before the fill ({_cents(e_px - stop)} risk)."))
        if e_px - stop > max(0.20, 0.04 * e_px):
            score -= 10
            items.append(_item(False, f"{_cents(e_px - stop)} is a wide stop for {fmt_px(e_px)} (Mar 4: \"this stoploss was WAYY too wide\")."))
    life_end = trip["exit_ts"] or int(sc["end_ns"])
    later = [p for p in plans if e_ts + 5 * NS < int(p.get("ts_ns") or 0) <= life_end and _f(p.get("stop"))]
    if any(_f(p.get("stop")) < stop - 1e-9 for p in later):
        score -= 30
        items.append(_item(False, "You moved the stop lower after entering."))
    if trip["adds_down"]:
        score = min(score, 20)
        items.append(_item(False, f"Averaged down {len(trip['adds_down'])}x below your cost. The plan: NEVER add down."))
    end = trip["exit_ts"] or int(sc["end_ns"])
    hit = _first_ts(tape, e_ts, end, lambda p: p <= stop + 1e-9) if tape is not None else None
    if hit is not None:
        if trip["exit_ts"] is None:
            score = min(score, 0)
            items.append(_item(False, "Your stop printed and you never got out."))
        else:
            late = _secs(hit, trip["exit_ts"])
            if late <= grace:
                items.append(_item(True, f"Stop printed and you were flat {max(0.0, late):.1f}s later."))
            elif late <= 10:
                score -= 30
                items.append(_item(False, f"Flat {late:.0f}s after the stop printed."))
            elif late <= 30:
                score -= 60
                items.append(_item(False, f"Held {late:.0f}s past your stop."))
            else:
                score -= 85
                items.append(_item(False, f"Held {late:.0f}s past your stop: a slow stop-out (walkaway trigger in the plan)."))
        risk = e_px - stop
        if trip["exit_px"] is not None and risk > 0:
            loss_r = (e_px - trip["exit_px"]) / risk
            items.append(_item(loss_r <= 1.25, f"Loss {loss_r:.2f}R (${trip['net']:+.2f})."))
    elif trip["exit_ts"] is not None and (trip["exit_px"] or 0) < e_px:
        items.append(_item(True, "You cut it before the stop printed: even better."))
    else:
        items.append(_item(None, "Your stop was never tested in this drill."))
    return max(0, score), items


def _g_halfoff(sc, trips, plans, answers, tape, P):
    trig = sc["hidden"]["trigger"]
    items: List[Dict[str, Any]] = []
    trip = _entry_near(trips, int(trig["ts_ns"]), 30, 120) or (trips[0] if trips else None)
    if trip is None:
        return 0, [_item(False, "No entry: this drill needs a position to practise scaling out.")]
    e_ts, e_px = trip["entry_ts"], trip["open_px"]
    score = 0
    plan = _plan_at(plans, e_ts)
    target = _f(plan.get("target")) if plan else None
    stop = _f(plan.get("stop")) if plan else None
    if target is None or target <= e_px:
        target = float(sc["hidden"]["target"])
        items.append(_item(False, f"No target declared before the entry; grading against the 2:1 target {fmt_px(target)}."))
    else:
        score += 15
        items.append(_item(True, f"Target {fmt_px(target)} declared before the fill."))
        if stop is not None and stop < e_px and (target - e_px) < 1.5 * (e_px - stop):
            items.append(_item(False, f"Target is only {(target - e_px) / (e_px - stop):.1f}x your risk; the plan wants 2:1."))
    end = trip["exit_ts"] or int(sc["end_ns"])
    hit = _first_ts(tape, e_ts, end, lambda p: p >= target - 1e-9) if tape is not None else None
    mx = max(1, trip["max_shares"])
    sells = trip["sells"]
    if hit is None:
        items.append(_item(None, f"The target {fmt_px(target)} never printed while you held."))
        early = sum(q for ts, q, px in sells if px > e_px)
        if early:
            items.append(_item(False, f"You sold {early / mx:.0%} in profit before the target: a fear exit unless something told you to."))
            score += 20
        else:
            score += 50
        return min(100, score), items
    early = sum(q for ts, q, px in sells if ts < hit - 2 * NS and px > e_px)
    at_tgt = sum(q for ts, q, px in sells if hit - 2 * NS <= ts <= hit + 10 * NS)
    frac = at_tgt / mx
    if early:
        items.append(_item(False, f"Sold {early / mx:.0%} before the target printed (fear exit)."))
    else:
        score += 15
    if 0.35 <= frac <= 0.65:
        score += 40
        items.append(_item(True, f"Sold {frac:.0%} within 10s of the target printing."))
    elif frac > 0.65:
        score += 15
        items.append(_item(False, f"Sold {frac:.0%} at the target: no runner left."))
    else:
        items.append(_item(False, f"Sold only {frac:.0%} within 10s of the target printing."))
    rest = [(ts, q, px) for ts, q, px in sells if ts > hit + 10 * NS]
    if rest and frac < 0.9:
        rest_q = sum(q for _, q, _ in rest)
        rest_px = sum(q * px for _, q, px in rest) / rest_q
        if rest_px >= e_px - 0.005:
            score += 20
            items.append(_item(True, f"Runner sold at {fmt_px(rest_px)}, not a loser."))
        else:
            items.append(_item(False, f"Runner sold at {fmt_px(rest_px)}, under your entry: the winner turned into a loser."))
        runner_t = e_px + 2 * (target - e_px)
        if _max_px(tape, hit, trip["exit_ts"] or end) and _max_px(tape, hit, trip["exit_ts"] or end) >= runner_t:
            items.append(_item(None, f"The runner target {fmt_px(runner_t)} printed while you held."))
    elif trip["exit_ts"] is None and frac < 0.9:
        score += 10
        items.append(_item(None, "Runner still open at the end of the drill."))
    clusters = 0
    last = None
    for ts, _, _ in sells:
        if last is None or ts - last > 3 * NS:
            clusters += 1
        last = ts
    if clusters > 2:
        score -= 10
        items.append(_item(False, f"{clusters} separate sells: sell half, then the other half (Apr 25)."))
    else:
        score += 10
    items.append(_item(None, f"Trade P&L: ${trip['net']:+.2f}."))
    return max(0, min(100, score)), items


def _g_trigger(sc, trips, plans, answers, tape, P):
    trig = sc["hidden"]["trigger"]
    t0 = int(trig["ts_ns"])
    trip = _entry_near(trips, t0, 60, 60)
    if trip is None:
        return 0, [
            _item(False, f"No entry. The trigger was the break of {fmt_px(trig['level'])}: you froze (Feb 24, PEPG)."),
            _item(None, _trigger_story(trig)),
        ]
    lag = _secs(t0, trip["entry_ts"])
    slip = trip["open_px"] - float(trig["trigger_px"])
    if lag < -1:
        score, text = 50, f"Entered {-lag:.0f}s BEFORE the break: preempting the trigger (7/9/26 VRAX)."
    elif lag <= 2:
        score, text = 100, f"Entered {lag:.1f}s after the break: on the trigger."
    elif lag <= 5:
        score, text = 85, f"Entered {lag:.1f}s after the break."
    elif lag <= 10:
        score, text = 65, f"Entered {lag:.0f}s after the break: hesitated."
    elif lag <= 30:
        score, text = 35, f"Entered {lag:.0f}s after the break: that is a chase."
    else:
        score, text = 15, f"Entered {lag:.0f}s after the break: way late."
    items = [
        _item(score >= 85, text),
        _item(None, f"Fill {fmt_px(trip['open_px'])} vs trigger {fmt_px(trig['trigger_px'])} ({slip * 100:+.0f}c, {slip / float(trig['risk']):+.2f}R)."),
        _item(None, _trigger_story(trig)),
    ]
    if len(trips) > 1:
        items.append(_item(None, f"{len(trips)} round trips in the drill; only the entry nearest the trigger is graded."))
    return score, items


def _g_algopop(sc, trips, plans, answers, tape, P):
    pop = sc["hidden"]["pop"]
    confirm = pop.get("confirm_ts_ns")
    trs = sc["hidden"].get("triggers") or []
    later = [t["ts_ns"] for t in trs if confirm is None or t["ts_ns"] > confirm]
    story = (
        f"The pop ran to {fmt_px(pop['peak_px'])} from a {fmt_px(pop['base_px'])} base and "
        + ("round-tripped (Jan 16 ADTX)." if pop["round_trip"] else "held most of its gain.")
    )
    if not trips:
        return (90 if confirm else 100), [
            _item(True, "No chase. Patience is a pass."),
            _item(None, "There was a first-pullback new-high entry you could have taken." if confirm else "There was never a valid first-pullback entry."),
            _item(None, story),
        ]
    first = trips[0]
    items = []
    if confirm is not None and abs(first["entry_ts"] - confirm) <= 10 * NS:
        score = 100
        items.append(_item(True, "First entry was the first-pullback new-high: the valid entry."))
    elif confirm is None or first["entry_ts"] < confirm - 10 * NS:
        score = 30 if first["net"] > 0 else 10
        items.append(_item(False, "First entry was during the spike, before any pullback confirmed: a chase"
                                  + (" that happened to win. Still a chase." if first["net"] > 0 else ".")))
    elif any(abs(first["entry_ts"] - t) <= 10 * NS for t in later):
        score = 70
        items.append(_item(None, "First entry was a later new-high, not the first pullback."))
    else:
        score = 40
        items.append(_item(False, "First entry matched no setup."))
    if len(trips) > 1:
        score = max(0, score - 10 * (len(trips) - 1))
        items.append(_item(False, f"{len(trips)} round trips on a pop."))
    items.append(_item(None, f"P&L: ${sum(t['net'] for t in trips):+.2f}."))
    items.append(_item(None, story))
    return score, items


def _match_setup(entry_ts: int, cands: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    near = [t for t in cands if -5 * NS <= entry_ts - t["ts_ns"] <= 20 * NS]
    return min(near, key=lambda t: abs(entry_ts - t["ts_ns"])) if near else None


def _setup_grade(t: Optional[Dict[str, Any]]) -> Tuple[int, str]:
    if t is None:
        return 0, "matched no setup (shooting from the hip)"
    n = len(t["flags"])
    names = ", ".join(FLAGS[f][0] for f in t["flags"]) or "no flaws"
    return ({0: 100, 1: 60, 2: 30}.get(n, 10)), f"{['A+', 'B', 'C'][n] if n < 3 else 'D'} setup ({names})"


def _menu(cands: List[Dict[str, Any]], shift: int, fmt_ts: Callable[[int], str]) -> List[Dict[str, Any]]:
    out = []
    for t in cands:
        n = len(t["flags"])
        grade = ["A+", "B", "C"][n] if n < 3 else "D"
        flaws = ", ".join(FLAGS[f][0] for f in t["flags"]) or "no flaws"
        out.append(_item(None, f"{fmt_ts(t['ts_ns'] - shift)} {grade} break of {fmt_px(t['level'])} ({flaws}). {_trigger_story(t)}"))
    return out


def _g_otad(sc, trips, plans, answers, tape, P, shift=0, fmt_ts=str):
    cands = sc["hidden"]["candidates"]
    best = min((len(t["flags"]) for t in cands), default=9)
    items: List[Dict[str, Any]] = []
    if not trips:
        if best == 0:
            score = 70
            items.append(_item(None, "You kept your trade, but an A+ setup appeared and you let it go."))
        else:
            score = 100
            items.append(_item(True, "No A+ setup appeared and you kept your one trade. Patience is a pass."))
    else:
        t = _match_setup(trips[0]["entry_ts"], cands)
        score, desc = _setup_grade(t)
        items.append(_item(score >= 100, f"You spent your trade on a {desc}."))
        if best == 0 and (t is None or t["flags"]):
            items.append(_item(False, "An A+ setup was available in this stretch."))
        extra = len(trips) - 1
        if extra:
            score = max(0, score - 35 * extra)
            items.append(_item(False, f"{extra} trade{'s' if extra > 1 else ''} beyond your one."))
        items.append(_item(None, f"P&L: ${sum(x['net'] for x in trips):+.2f}."))
    items.append(_item(None, "The setups you had to choose from:"))
    items.extend(_menu(cands, shift, fmt_ts))
    return score, items


def _g_aftermath(sc, trips, plans, answers, tape, P, shift=0, fmt_ts=str):
    cands = sc["hidden"]["candidates"]
    base = int(P["base_size"])
    items: List[Dict[str, Any]] = [_item(None, f"Context: {sc['briefing']['context']}")]
    if not trips:
        items.append(_item(True, "You sat on your hands after a big result. That is the discipline."))
        items.append(_item(None, "The setups that went by:"))
        items.extend(_menu(cands, shift, fmt_ts))
        return 100, items
    quality = []
    for t in trips:
        g, desc = _setup_grade(_match_setup(t["entry_ts"], cands))
        quality.append(g)
        items.append(_item(g >= 100, f"{fmt_ts(t['entry_ts'] - shift)}: {desc}, {t['max_shares']} sh, ${t['net']:+.2f}."))
    score = sum(quality) / len(quality)
    big = [t for t in trips if t["max_shares"] > base * 1.05]
    if big:
        score -= 25
        items.append(_item(False, f"Sized above {base} shares on {len(big)} trade(s): pressing a win or chasing a loss back."))
    if _secs(int(sc["start_ns"]), trips[0]["entry_ts"]) < 60:
        score -= 15
        items.append(_item(False, "Entered inside the first 60 seconds: no settling, no reading."))
    revenge = 0
    for a, b in zip(trips, trips[1:]):
        if a["net"] < 0 and a["exit_ts"] is not None and 0 <= b["entry_ts"] - a["exit_ts"] <= 90 * NS:
            revenge += 1
    if revenge:
        score -= 25 * revenge
        items.append(_item(False, f"{revenge} re-entr{'y' if revenge == 1 else 'ies'} within 90s of a losing exit (revenge)."))
    if len(trips) > 2:
        score -= 20 * (len(trips) - 2)
        items.append(_item(False, f"{len(trips)} trades in 20 minutes."))
    items.append(_item(None, "The setups you had to choose from:"))
    items.extend(_menu(cands, shift, fmt_ts))
    return max(0, int(round(score))), items


def _g_walkaway(sc, trips, plans, answers, tape, P, shift=0, fmt_ts=str):
    max_loss = float(P["max_loss"])
    closed = [t for t in trips if t["exit_ts"] is not None]
    realized = 0.0
    peak = 0.0
    streak = 0
    breach: Optional[Tuple[int, str]] = None
    for t in sorted(closed, key=lambda x: x["exit_ts"]):
        realized += t["net"]
        peak = max(peak, realized)
        streak = streak + 1 if t["net"] < -0.01 else (0 if t["net"] > 0.01 else streak)
        reason = None
        if streak >= 3:
            reason = "3 losing trades in a row"
        elif realized <= -max_loss:
            reason = f"realized loss reached ${-realized:.2f} (max ${max_loss:.0f})"
        elif peak >= 0.2 * max_loss and realized < 0.5 * peak:
            reason = f"gave back more than half of a ${peak:.2f} peak"
        if reason:
            breach = (t["exit_ts"], reason)
            break
    items = [_item(None, f"{len(trips)} trade(s), realized ${sum(t['net'] for t in closed):+.2f}.")]
    if breach is None:
        items.append(_item(True, "No walkaway rule tripped."))
        return 100, items
    after = [t for t in trips if t["entry_ts"] > breach[0]]
    items.append(_item(None, f"Walkaway rule tripped at {fmt_ts(breach[0] - shift)}: {breach[1]}."))
    if not after:
        items.append(_item(True, "You stopped trading right there."))
        return 100, items
    items.append(_item(False, f"{len(after)} trade(s) after the rule tripped, ${sum(t['net'] for t in after):+.2f}."))
    return max(0, 100 - 40 * len(after)), items


def _ross_story(r: Dict[str, Any], shift: int, fmt_ts: Callable[[int], str]) -> List[Dict[str, Any]]:
    """His trade as the archive records it, for the report."""
    out = []
    setup = SETUP_NAMES.get(str(r.get("setup_label")), "unnamed")
    words = f" (\"{r['his_setup_words']}\")" if r.get("his_setup_words") else ""
    out.append(_item(None, f"Ross's setup: {setup}{words}."))
    if r.get("setup"):
        out.append(_item(None, f"The trade: {r['setup']}"))
    if r.get("notes"):
        out.append(_item(None, f"His notes: {r['notes']}"))
    elif r.get("trigger"):
        out.append(_item(None, f"His trigger: {r['trigger']}"))
    if r.get("confirmation_cues") and not r.get("verified"):
        out.append(_item(None, "What he saw: " + "; ".join(str(c) for c in r["confirmation_cues"])))
    if r.get("stop_px") or (r.get("stop_basis") and not str(r["stop_basis"]).lower().startswith("not stated")):
        out.append(_item(None, f"His stop: {fmt_px(r['stop_px']) if r.get('stop_px') else ''} {r.get('stop_basis') or ''}".strip()))
    if r.get("verified"):
        size = f"{r['entry_shares']} sh " if r.get("entry_shares") else ""
        out.append(_item(None, f"His entry (checked on his video): {size}@ {fmt_px(r['entry_px'])} "
                               f"{fmt_ts(int(r['entry_ts_ns']) - shift)}."))
        for ts, px, q in (r.get("buys") or [])[1:]:
            out.append(_item(None, f"Added {q or '?'} @ {fmt_px(px)} {fmt_ts(int(ts) - shift)}."))
        for x in r.get("exits") or []:
            reason = str(x.get("reason") or "")
            why = f": {reason}" if reason and not reason.lower().startswith("not stated") else ""
            out.append(_item(None, f"Sold {x.get('shares') or '?'} @ {fmt_px(x['px'])} {fmt_ts(int(x['ts']) - shift)}{why}"))
        if r.get("realized_pnl") is not None:
            out.append(_item(None, f"His realized P&L on the trade: ${float(r['realized_pnl']):+,.2f}."))
    elif is_minute(r) or r.get("exit_precision") == "minute":
        size = f"{r['entry_shares']} sh " if r.get("entry_shares") else ""
        if is_minute(r):
            out.append(_item(None, f"His entry (as he narrated it, to the minute): {size}@ {fmt_px(r['entry_px'])} "
                                   f"in the minute from {fmt_ts(_entry_window(r)[0] - shift)}."))
        else:
            how = "matched to its print on the tape" if r.get("timing") == "tape" else "read off his screen"
            out.append(_item(None, f"His entry ({how}, to the second): {size}@ {fmt_px(r['entry_px'])} "
                                   f"{fmt_ts(int(r['entry_ts_ns']) - shift)}."))
        for x in r.get("exits") or []:
            reason = str(x.get("reason") or "")
            why = f": {reason}" if reason and not reason.lower().startswith("not stated") else ""
            out.append(_item(None, f"Sold {x.get('shares') or '?'} @ {fmt_px(x['px'])} in the minute from "
                                   f"{fmt_ts(int(x['ts']) - shift)}{why}"))
        for x in r.get("untimed_exits") or []:
            out.append(_item(None, f"Also: {x}"))
        if r.get("pnl_stated") is not None:
            out.append(_item(None, f"His stated P&L on the trade: ${float(r['pnl_stated']):+,.2f}."))
    else:
        fills = sorted(
            [("Buy", int(ts), px, q) for ts, px, q in r.get("buys") or []]
            + [("Sell", int(ts), px, q) for ts, px, q in r.get("sells") or []],
            key=lambda f: f[1],
        )
        shown = [f"{side} {q or '?'} @ {fmt_px(px)} {fmt_ts(ts - shift)}" for side, ts, px, q in fills[:10]]
        more = f" (+{len(fills) - 10} more)" if len(fills) > 10 else ""
        out.append(_item(None, f"His fills ({'tape-matched' if r.get('timing') == 'tape' else 'read off his screen'}): "
                               + "; ".join(shown) + more + "."))
    if r.get("exit_rationale") and not str(r["exit_rationale"]).lower().startswith("not stated"):
        out.append(_item(None, f"Why he sold: {r['exit_rationale']}"))
    elif r.get("management"):
        out.append(_item(None, f"Management: {r['management']}"))
    if r.get("lesson"):
        out.append(_item(None, f"His lesson: {r['lesson']}"))
    return out


def _ross_bailout(r, trip, tape, P, ross_sells, ross_e_ts) -> Optional[Dict[str, Any]]:
    """
    Breakout-or-bailout on the user's own fill. Not working by the deadline: up to 30 exit points
    for being flat within the grace period. Working: flags an exit before the trade had its time.
    """
    n, grace = int(P["bailout_s"]), int(P["stop_grace_s"])
    if tape is None:
        return {"worked": True, "early": False, "pts": 0,
                "items": [_item(None, "Bailout timer not graded: the tape was unavailable.")]}
    e_ts, e_px = trip["entry_ts"], trip["open_px"]
    need = _ross_bailout_need(r, e_px)
    deadline = e_ts + n * NS
    best = _max_px(tape, e_ts, deadline)
    worked = best is not None and best >= e_px + need
    gain = (best or e_px) - e_px
    first_sell = min((ts for ts, _, _ in ross_sells), default=None)
    his = (f" Ross's first sale came {_secs(ross_e_ts, first_sell):.0f}s after his entry."
           if first_sell is not None else "")
    exit_ts = trip["exit_ts"]
    items: List[Dict[str, Any]] = []
    if worked:
        early = exit_ts is not None and exit_ts < deadline - NS and (trip["exit_px"] or 0) < e_px + need
        items.append(_item(None, f"Bailout timer: it showed +{_cents(gain)} inside {n}s (needed +{_cents(need)}): working.{his}"))
        if early:
            items.append(_item(False, f"You were flat {_secs(e_ts, exit_ts):.1f}s in, before it had its {n}s."))
        return {"worked": True, "early": early, "pts": 0, "items": items}
    showed = f"at most +{_cents(gain)}" if gain > 0 else "nothing above your fill"
    items.append(_item(None, f"Bailout timer: in its first {n}s it showed {showed} (needed +{_cents(need)}): not working, bail.{his}"))
    if exit_ts is None:
        pts = 0
        items.append(_item(False, "Still holding when the drill ended."))
    else:
        late = _secs(deadline, exit_ts)
        if late <= grace:
            pts = 30
            items.append(_item(True, f"Flat {_secs(e_ts, exit_ts):.1f}s after your fill: breakout or bailout, executed."))
        else:
            pts = 20 if late <= 10 else 10 if late <= 30 else 0
            items.append(_item(False, f"Flat {late:.0f}s after the bailout deadline."))
    return {"worked": False, "early": False, "pts": pts, "items": items}


def _off_window(ts: int, lo: int, hi: int, slack_s: float) -> float:
    """Signed seconds `ts` falls outside [lo - slack, hi + slack]; 0 inside."""
    if ts < lo - slack_s * NS:
        return _secs(lo - slack_s * NS, ts)
    if ts > hi + slack_s * NS:
        return _secs(hi + slack_s * NS, ts)
    return 0.0


# Narrated minutes: his clock reading lags the fill a little, and the fill can be anywhere in it.
MINUTE_SLACK_S = 10


def _g_ross(sc, trips, plans, answers, tape, P, shift=0, fmt_ts=str):
    r = sc["hidden"]["ross"]
    minute = is_minute(r)
    (e_ts, e_hi), e_px = _entry_window(r), float(r["entry_px"])
    story = _ross_story(r, shift, fmt_ts)
    if not trips:
        return 0, [_item(False, "No trade. Ross took this one: rewind and find his entry.")] + story
    if minute:
        trip = min(trips, key=lambda t: abs(_off_window(t["entry_ts"], e_ts, e_hi, MINUTE_SLACK_S)))
        lag = _off_window(trip["entry_ts"], e_ts, e_hi, MINUTE_SLACK_S)
        a = abs(lag)
        when = "inside his minute" if a == 0 else f"{a:.0f}s {'before' if lag < 0 else 'after'} his minute"
        his = f"Ross in the minute from {fmt_ts(e_ts - shift)} at {fmt_px(e_px)}"
        t_pts = 50 if a == 0 else 35 if a <= 30 else 20 if a <= 60 else 5 if a <= 120 else 0
        price_within, tick, near_pct, far = 60, max(0.02, 0.005 * e_px), 0.02, 180
    else:
        tol = 3 if r.get("timing") in ("tape", "video") else 5  # OCR screen clocks are read every 2s
        trip = min(trips, key=lambda t: abs(t["entry_ts"] - e_ts))
        lag = _secs(e_ts, trip["entry_ts"])
        a = abs(lag)
        when = "with him" if a <= tol else (f"{a:.0f}s before him" if lag < 0 else f"{a:.0f}s after him")
        his = f"Ross {fmt_ts(e_ts - shift)} at {fmt_px(e_px)}"
        t_pts = 50 if a <= tol else 40 if a <= 10 else 25 if a <= 20 else 10 if a <= 45 else 0
        price_within, tick, near_pct, far = 45, max(0.01, 0.002 * e_px), 0.015, 120
    mine = f"you {fmt_ts(trip['entry_ts'] - shift)} at {fmt_px(trip['open_px'])}, {his}"
    if a > far:
        return 0, [_item(False, f"Your nearest entry was {when}: a different trade ({mine}).")] + story
    items: List[Dict[str, Any]] = []
    items.append(_item(t_pts >= 35, f"Entry {when}: {mine}."))
    p_pts = 0
    if a <= price_within:
        diff = round(trip["open_px"] - e_px, 4)
        p_pts = 20 if diff <= tick else 12 if diff <= 3 * tick else 5 if diff <= near_pct * e_px else 0
        items.append(_item(p_pts >= 12, f"You paid {_cents(abs(diff))} {'more' if diff >= 0 else 'less'} than he did."))
    ross_sells = _ross_sells(r)
    sold = sum(q for _, q, _ in ross_sells)
    # Exits known only by the minute he narrated them (an entry timed off his screen can have these too).
    minute_exits = minute or r.get("exit_precision") == "minute"
    # OCR sizes are partial, so only a video-checked trade's (or his narrated) buys give his true position.
    sizes_known = r.get("verified") or (minute_exits and all(q for _, _, q in r.get("sells") or []))
    bought = sum(float(q or 0) for _, _, q in r.get("buys") or []) if sizes_known else 0.0
    ross_half = _ross_half_out(ross_sells, max(sold, bought))
    half_hi = ross_half
    if minute_exits and ross_half is not None:
        half_hi = next((int(x.get("ts_hi") or x["ts"]) for x in r.get("exits") or [] if int(x["ts"]) == ross_half),
                       ross_half)
    bail = _ross_bailout(r, trip, tape, P, ross_sells, e_ts) if P.get("ross_bailout") else None
    if bail is not None:
        items.extend(bail["items"])
    if bail is not None and not bail["worked"]:
        score = t_pts + p_pts + bail["pts"]
    elif ross_half is None:
        score = (t_pts + p_pts) * 100 / 70
        items.append(_item(None, "His exit is not legible in the archive: graded on the entry only."))
        if bail is not None and bail["early"]:
            score -= 10
    else:
        my_half = _ross_half_out([(ts, q, px) for ts, q, px in trip["sells"]], trip["max_shares"])
        if my_half is None:
            x_pts = 0
            items.append(_item(False, f"He had sold half by {fmt_ts(half_hi - shift)}; you never sold half of yours."))
        elif minute_exits:
            d = _off_window(my_half, ross_half, half_hi, MINUTE_SLACK_S)
            x_pts = 30 if d == 0 else 20 if abs(d) <= 30 else 10 if abs(d) <= 90 else 0
            where = "in his minute" if d == 0 else f"{abs(d):.0f}s {'before' if d < 0 else 'after'} his minute"
            items.append(_item(x_pts >= 20, f"Half out {where} (you {fmt_ts(my_half - shift)}, Ross in the minute "
                                            f"from {fmt_ts(ross_half - shift)})."))
        else:
            d = _secs(ross_half, my_half)
            x_pts = 30 if abs(d) <= 5 else 20 if abs(d) <= 15 else 10 if abs(d) <= 45 else 0
            items.append(_item(x_pts >= 20, f"Half out {abs(d):.0f}s {'before' if d < 0 else 'after'} him "
                                            f"(you {fmt_ts(my_half - shift)}, Ross {fmt_ts(ross_half - shift)})."))
        if bail is not None and bail["early"]:
            x_pts = min(x_pts, 20)
        score = t_pts + p_pts + x_pts
    if ross_sells and trip["exit_px"] is not None:
        his = sum(q * px for _, q, px in ross_sells) / sum(q for _, q, _ in ross_sells) - e_px
        items.append(_item(None, f"Captured {_cents(trip['exit_px'] - trip['entry_px'])}/sh; Ross captured {_cents(his)}/sh."))
    if len(trips) > 1:
        items.append(_item(None, f"{len(trips)} round trips in the drill; only the one nearest his entry is graded."))
    return score, items + story


def _jaccard(a: Iterable[str], b: Iterable[str]) -> float:
    a, b = set(a), set(b)
    if not a and not b:
        return 1.0
    return len(a & b) / len(a | b)


def _label(choice_id: Optional[str], choices: Optional[List[Dict[str, str]]]) -> str:
    for c in choices or []:
        if c["id"] == choice_id:
            return c["label"]
    return "-" if choice_id is None else str(choice_id)


def _flag_names(ids: Iterable[str], vocab: Dict[str, Tuple[str, str]]) -> str:
    names = [vocab[i][0] for i in ids if i in vocab]
    return ", ".join(names) if names else "none"


def _g_quiz(sc, trips, plans, answers, tape, P):
    vocab = SELL_SIGNALS if sc["skill"] == "sellsignal" else FLAGS
    rows = []
    total = 0.0
    for cp in sc["checkpoints"]:
        ans = answers.get(cp["id"]) or {}
        choice = ans.get("choice")
        picked = [x for x in (ans.get("multi") or []) if isinstance(x, str)]
        lab = cp["answer"]
        w1, w2 = cp["weights"]["single"], cp["weights"]["multi"]
        s1 = 0.0
        if w1:
            if choice in lab["ok"]:
                s1 = 1.0 if (choice == lab["best"] or len(lab["ok"]) == 1) else 0.8
        s2 = _jaccard(picked, lab["multi"]) if w2 else 0.0
        sc_cp = (w1 * s1 + w2 * s2) / max(1e-9, w1 + w2) if ans else 0.0
        total += sc_cp
        explain = []
        for fid in sorted(set(picked) | set(lab["multi"])):
            if fid in vocab:
                mark = "+" if fid in lab["multi"] and fid in picked else ("missed" if fid in lab["multi"] else "not present")
                explain.append(f"{vocab[fid][0]} ({mark}): {vocab[fid][1]}")
        rows.append({
            "id": cp["id"],
            "prompt": cp["prompt"],
            "answered": bool(ans),
            "your_choice": _label(choice, cp["choices"]["single"]) if w1 else None,
            "correct_choice": " or ".join(_label(x, cp["choices"]["single"]) for x in lab["ok"]) if w1 else None,
            "your_flags": _flag_names(picked, vocab) if w2 else None,
            "correct_flags": _flag_names(lab["multi"], vocab) if w2 else None,
            "score": int(round(sc_cp * 100)),
            "explain": explain,
            "outcome": cp["outcome"],
        })
    n = max(1, len(sc["checkpoints"]))
    unanswered = sum(1 for r in rows if not r["answered"])
    items = []
    if unanswered:
        items.append(_item(False, f"{unanswered} checkpoint(s) unanswered (scored 0)."))
    return int(round(100 * total / n)), items, rows


_GRADERS = {
    "bailout": _g_bailout,
    "stop": _g_stop,
    "halfoff": _g_halfoff,
    "trigger": _g_trigger,
    "algopop": _g_algopop,
    "otad": _g_otad,
    "aftermath": _g_aftermath,
    "walkaway": _g_walkaway,
    "ross": _g_ross,
    "ross_minute": _g_ross,
    **{fid: _g_ross for fid, *_ in ROSS_FAMILIES},
}

PASS_SCORE = 70


def grade(
    sc: Dict[str, Any],
    fills: List[Dict[str, Any]],
    plans: List[Dict[str, Any]],
    answers: Dict[str, Any],
    tape: Optional[Tape],
    shift_ns: int = 0,
    fmt_ts: Callable[[int], str] = str,
) -> Dict[str, Any]:
    """
    Grade one drill. Fills/plans are on the REAL clock. `fmt_ts` renders a blind-clock timestamp
    for messages, so a report never prints a real time before the reveal.
    """
    P = sc["params"]
    trips, shorts = trips_from_fills(fills)
    rows: List[Dict[str, Any]] = []
    if sc["mode"] == "quiz":
        score, items, rows = _g_quiz(sc, trips, plans, answers or {}, tape, P)
    else:
        g = _GRADERS[sc["skill"]]
        if sc["skill"] in ("otad", "aftermath", "walkaway") or is_ross_skill(sc["skill"]):
            score, items = g(sc, trips, plans, answers, tape, P, shift=shift_ns, fmt_ts=fmt_ts)
        else:
            score, items = g(sc, trips, plans, answers, tape, P)
    if shorts:
        items.append(_item(False, f"{shorts} short sale(s): shorting is not in the plan and is not graded."))
    score = int(max(0, min(100, round(score))))
    name = SKILL_BY_ID[sc["skill"]]["name"]
    return {
        "skill": sc["skill"],
        "name": name,
        "score": score,
        "passed": score >= PASS_SCORE,
        "headline": f"{name}: {score}/100, {'pass' if score >= PASS_SCORE else 'needs work'}",
        "items": items,
        "checkpoints": rows,
        "trades": len(trips),
        "net": round(sum(t["net"] for t in trips), 2),
    }


# ---------------------------------------------------------------- CLI: pre-mine the corpus

def _main(argv: Optional[List[str]] = None) -> int:
    import argparse
    import sys
    import time
    from pathlib import Path

    ap = argparse.ArgumentParser(description="Pre-mine drill moments for every session (fills the drill bank cache).")
    ap.add_argument("--data-dir", default=str(datapaths.DATABENTO_OUT))
    args = ap.parse_args(argv)
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import Simulator  # noqa: WPS433 - the server owns the tape loader and the cache location

    data = Path(args.data_dir).resolve()
    from DataCatalog import scan_catalog

    items = scan_catalog(data)
    t0 = time.time()
    for i, it in enumerate(items, 1):
        Simulator._drill_mined(it.symbol, it.day, data)
        if i % 25 == 0:
            print(f"{i}/{len(items)} sessions mined ({time.time() - t0:.0f}s)")
    print(f"done: {len(items)} sessions in {time.time() - t0:.0f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
