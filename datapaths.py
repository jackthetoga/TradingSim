"""Where data lives.

Code lives in the git checkouts (``~/Documents/TradingSim``, ``~/Documents/RCTrader``).
Data -- the Databento corpus, exported bot runs, practice sessions, Ross replay/label files,
caches -- lives outside them, under one root::

    ~/Documents/TradingData/
        TradingSim/    databento_out/ botruns/ practicesessions/ Data/ross_*/ Data/float.csv ...
        RCTrader/      journal/ data/ runs.jsonl ross_clone/ research_outputs/ ...

Under ``TradingData/TradingSim`` every data file sits at the same relative path it had in the
checkout (``databento_out/...``, ``Data/ross_replays/...``), so ``<checkout>/X`` became
``<SIM_DATA>/X``.

Override the root with the ``TRADING_DATA_DIR`` environment variable.  The same helper exists
in RCTrader (``rcbot/paths.py``); keep the two in step.

Importing this module never touches the filesystem.
"""
from __future__ import annotations

import os
from pathlib import Path

REPO = Path(__file__).resolve().parent
"""The TradingSim checkout (code, Configs/, web/)."""

TRADING_DATA_DIR = Path(
    os.environ.get("TRADING_DATA_DIR") or (Path.home() / "Documents" / "TradingData")
).expanduser()

SIM_DATA = TRADING_DATA_DIR / "TradingSim"
"""Everything TradingSim reads or writes that is data rather than code."""

RC_DATA = TRADING_DATA_DIR / "RCTrader"
"""RCTrader's data (journals, Ross labels, the Ross video archive, ...)."""

# --- tape corpus -------------------------------------------------------------------
DATABENTO_OUT = SIM_DATA / "databento_out"
DATABENTO_TEST = SIM_DATA / "databento_test"
VENDOR_OHLCV_BACKUP = SIM_DATA / "vendor_ohlcv_backup"

# --- results written by the app -----------------------------------------------------
BOTRUNS = SIM_DATA / "botruns"
PRACTICESESSIONS = SIM_DATA / "practicesessions"

# --- Data/ (the scripts stay in the checkout; their products live here) --------------
DATA_FILES = SIM_DATA / "Data"
FLOAT_CSV = DATA_FILES / "float.csv"
PAIRS_ALL_CSV = DATA_FILES / "downloaded_pairs.all.csv"
PAIRS_DATABENTO_OUT_CSV = DATA_FILES / "downloaded_pairs.databento_out.csv"
PAIRS_DATABENTO_OUT2_CSV = DATA_FILES / "downloaded_pairs.databento_out2.csv"
ROSS_LTA = DATA_FILES / "ross_lta"
ROSS_REPLAYS_DIR = DATA_FILES / "ross_replays"
ROSS_REPLAYS = ROSS_REPLAYS_DIR / "ross_replays.json"
ROSS_OCR_CACHE = DATA_FILES / "ross_ocr_cache"
ROSS_YOUTUBE = DATA_FILES / "ross_youtube"

# --- Ross Cameron Live Trading Archive (lives with RCTrader's data) ------------------
ROSS_ARCHIVE = RC_DATA / "data" / "ross_archive" / "Ross Cameron Live Trading Archive"


def rctrader_repo() -> Path:
    """The RCTrader *checkout* (code: tools/export_clean_tape.py, ...).  Not its data."""
    return Path(os.environ.get("RCTRADER_DIR") or (Path.home() / "Documents" / "RCTrader")).expanduser()
