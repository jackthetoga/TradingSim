"""Daily market file contract v1. Also vendored in TradingSim/market_files.py.

Legacy prefixes describe a layout, NOT a publisher. Never infer a source from
the date alone. Flat directories must contain one product per day and kind.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import NamedTuple


BOOK = "mbp-10"
TAPE = "trades"
BARS = ("ohlcv-1s", "ohlcv-10s", "ohlcv-1m", "ohlcv-5m")
DEPTH = "DATABENTO.XNAS_EDGX_BATS"
_TAPES = ("DATABENTO.XNAS_BASIC", "DATABENTO.XNAS_ITCH", "DATABENTO.EQUS_MINI",
          "IBKR.ALLLAST", "IBKR.LAST", "RCT.RECORDED")
_SOURCES = {
    BOOK: (DEPTH, "DATABENTO.XNAS_ITCH", "IBKR.SMARTDEPTH", "IBKR.DEPTH", "RCT.RECORDED"),
    TAPE: _TAPES,
    **{kind: ("DATABENTO.BATS_PITCH", "DERIVED.TRADES", "DERIVED.BARS", "IBKR.TRADES")
       for kind in BARS},
}


class Product(NamedTuple):
    source: str | None  # None for every legacy file, including XNAS.ITCH
    day: str
    kind: str


def _legacy(kind):
    return "XNAS.ITCH" if kind == BOOK else "EQUS.MINI"


def filename(day: str, kind: str, source: str | None = None) -> str:
    if date.fromisoformat(day).isoformat() != day or kind not in _SOURCES:
        raise ValueError(f"Invalid daily product: {day} {kind}")
    if source is not None and source not in _SOURCES[kind]:
        raise ValueError(f"Unsupported source for {kind}: {source}")
    return f"{source or _legacy(kind)}.{day}.{kind}.parquet"


def parse(path: str | Path) -> Product:
    prefix, day, kind, ext = Path(path).name.rsplit(".", 3)
    source = None if prefix == _legacy(kind) else prefix
    if ext != "parquet" or filename(day, kind, source) != Path(path).name:
        raise ValueError(f"Not a daily market file: {path}")
    return Product(source, day, kind)


def _select(paths):
    # A migration can leave a legacy symlink. Two different files are ambiguous,
    # even when one has a more descriptive name. Never silently mix providers.
    if len(paths) > 1:
        if any(not paths[0].samefile(other) for other in paths[1:]):
            raise ValueError(f"Conflicting market files: {paths}")
        paths = [p for p in paths if parse(p).source is not None]
        if len(paths) != 1:
            raise ValueError(f"Conflicting market sources: {paths}")
    return paths[0]


def resolve(root: str | Path, day: str, kind: str, *, source: str | None = None) -> Path:
    """Read either layout. Writers supply source for new files and resume legacy in place."""
    root = Path(root)
    default = root / filename(day, kind, source)
    paths = [root / f"{prefix}.{day}.{kind}.parquet"
             for prefix in (*_SOURCES[kind], _legacy(kind))]
    existing = [p for p in paths if p.is_file()]
    if not existing:
        if source and any(p.is_symlink() for p in paths):
            raise ValueError(f"Dangling market file link for {day} {kind} in {root}")
        return default
    chosen = _select(existing)
    if source and parse(chosen).source not in (None, source):
        raise ValueError(f"Cannot write {source} over {chosen}")
    return chosen


def discover(root: str | Path, kind: str | None = None) -> list[tuple[str, str, Path]]:
    """Sorted (day, kind, path), excluding backups, partial files and duplicate aliases."""
    if kind is not None and kind not in _SOURCES:
        raise ValueError(kind)
    files = {}
    for path in Path(root).glob(f"*.{kind or '*'}.parquet"):
        try:
            product = parse(path)
        except ValueError:
            continue
        if path.is_file():
            files.setdefault((product.day, product.kind), []).append(path)
    return [(day, k, _select(paths)) for (day, k), paths in sorted(files.items())]
