"""Paths and settings shared by the OCR pipeline, and Ross's tape on our downloaded sessions."""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[2]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files  # noqa: E402
HERE = Path(__file__).resolve().parent
ET = ZoneInfo("America/New_York")


@dataclass
class Config:
    archive: Path = datapaths.ROSS_ARCHIVE
    cache: Path = Path(os.environ.get("ROSS_OCR_CACHE") or datapaths.ROSS_OCR_CACHE)
    data_dir: Path = datapaths.DATABENTO_OUT
    examples: Path = datapaths.ROSS_LTA / "ross_lta_setup_examples.jsonl"
    manifest: Path = HERE / "videos.json"
    workers: int = 6
    _tapes: Dict[Tuple[str, str], Tuple[np.ndarray, np.ndarray, np.ndarray]] = field(default_factory=dict, repr=False)

    def video(self, vid: str) -> Path:
        return self.archive / "video" / f"{vid}.mp4"

    def bin(self, name: str) -> str:
        return str(self.cache / "bin" / name)

    def dir(self, name: str) -> Path:
        d = self.cache / name
        d.mkdir(parents=True, exist_ok=True)
        return d


CFG = Config()


def day0(day: str) -> int:
    """Unix seconds at midnight ET of `day`."""
    y, m, d = map(int, day.split("-"))
    return int(datetime(y, m, d, tzinfo=ET).timestamp())


def _tape(day: str, sym: str) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    k = (day, sym)
    if k not in CFG._tapes:
        path = market_files.resolve(CFG.data_dir, day, market_files.TAPE)
        tab = pq.read_table(path, columns=["ts_event", "price", "size"], filters=[("symbol", "=", sym)])
        ts = tab["ts_event"]
        if pa.types.is_timestamp(ts.type):
            ts = ts.cast(pa.timestamp("ns")).cast(pa.int64())
        ts = ts.to_numpy().astype(np.int64)
        px = tab["price"].to_numpy().astype(float)
        if pa.types.is_integer(tab["price"].type):
            px = px / 1e9
        sz = tab["size"].to_numpy().astype(np.int64)
        o = np.argsort(ts, kind="stable")
        CFG._tapes[k] = (ts[o], px[o], sz[o])
    return CFG._tapes[k]


def window(day: str, sym: str, t0: float, t1: float) -> List[Tuple[float, float, int]]:
    """Prints [(seconds after midnight ET, price, size)] with t0 <= t < t1 (seconds after midnight ET)."""
    ts, px, sz = _tape(day, sym)
    b = day0(day)
    lo, hi = np.searchsorted(ts, int((b + t0) * 1e9)), np.searchsorted(ts, int((b + t1) * 1e9))
    return [((ts[i] / 1e9 - b), px[i], int(sz[i])) for i in range(lo, hi)]


def hms(sec: float) -> str:
    return f"{int(sec) // 3600:02d}:{int(sec) % 3600 // 60:02d}:{sec % 60:06.3f}"
