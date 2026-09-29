# IBKR Live Recording Runbook

Operating guide for capturing live Level 2 + Time & Sales from IBKR into simulator-ready parquet
via `Data/record_ibkr.py`.

---

## Tomorrow's runbook

**Before the open (do the first two steps by ~6:45 ET):**

1. **Launch IB Gateway** (preferred over TWS for long sessions) and log into your **live** account — not paper. While you're in there, set the auto-logoff/restart time to something outside your recording window, or Gateway will disconnect you mid-session.

2. **Verify the subscriptions actually went live.** Market data subs often don't activate until the next session, so check before you're depending on it:

```bash
conda activate TradingProject
python Data/record_ibkr.py --probe AAPL
```

That `conda activate` matters — yesterday's `ModuleNotFoundError: No module named 'ib_async'` was base Python. You want `entitled Depth: NASDAQ` (or similar) in the output. If Depth still says `(none)`, the subscription hasn't propagated and nothing else will work.

Also read the line about price levels. If it says 20 raw rows collapsed to 8 levels, bump `--depth-rows` until you're filling all 10.

3. **Start the recorder empty**, with the console live:

```bash
python Data/record_ibkr.py --end 10:30 --depth-rows 20
```

Leave that terminal open. It's now idle, waiting for you.

4. **As stocks hit your scanner, type the ticker.** Just the symbol, nothing else:

```
> ABCD
+ ABCD recording  (1/3 depth subs)
> EFGH
+ EFGH recording  (2/3 depth subs)
```

You get three at a time. When one dies, free the slot — the capture so far is kept, and re-adding later appends to it:

```
> drop ABCD
> list
```

5. **At 10:30 it stops itself** and writes the parquet, or type `quit` to stop early. Then launch `python Simulator/Simulator.py` and the session is in the Load dropdown.

If it ever crashes, nothing is lost — `python Data/record_ibkr.py --day 2026-07-28 --finalize-only` rebuilds from the spool.

If you'd rather have the scanner drive it directly, have it write tickers to a file and run with `--watch-file /tmp/watchlist.txt` instead of typing.

---

## Pitfalls

- **Live login, not paper.** Paper accounts do not carry market data entitlements.
- **Gateway auto-restart** will kill a session mid-recording. Move it outside your window.
- **One API client per `clientId`.** If something else is already connected on the same id, pass `--client-id` with a different number.
- **Subscription changes may not take effect until the next session.** If `--probe` shows no depth, there is nothing to do but wait and retry.
- **`conda activate TradingProject` first.** Base Python does not have `ib_async`.
- `--finalize-only` takes `--day` as the date of the session you recorded, matching the spool directory under `.ibkr_spool/`.

## Concurrency limits

IBKR allows **3 simultaneous depth subscriptions** and **5 tick-by-tick subscriptions** on a default
100-line allocation. The recorder enforces the depth cap and tells you the count as you add symbols
(`1/3 depth subs`). `drop` frees a slot without discarding what you already captured.

## Depth venue coverage

TotalView gives you Nasdaq depth. IBKR's `isSmartDepth=True` consolidates across whatever you are
entitled to. You are not getting ARCA, BATS, BEX or NYSE depth without those separate subscriptions.

Because the tape stays consolidated while the book is Nasdaq-weighted, the two biases run in
opposite directions: market orders sweep a thinner book than reality and **overstate slippage**,
while passive limits see full consolidated tape volume flowing past thinner displayed size, so the
`queueAhead` model **fills you too easily**. Aggressive entries look worse than real life, passive
entries look better.

> Historical Databento captures had a related but separate defect — per-venue MBP-10 files were
> row-concatenated rather than consolidated, leaving each file unsorted and breaking the Simulator's
> binary search. That is fixed; see `Data/consolidate_mbp10.py`.
