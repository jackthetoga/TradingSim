"""
Shared fixtures.

Simulator/Simulator.py cannot be imported directly in a bare test environment: it constructs a
FastAPI app at module scope. The helper below extracts the pure data-access helpers by source and
executes them in an isolated namespace, so the tests exercise the real shipped implementations
without needing the web stack installed.
"""

from __future__ import annotations

import ast
import textwrap
from pathlib import Path
from typing import Any, Dict, Iterable

import pytest

SIMULATOR_PY = Path(__file__).resolve().parents[1] / "Simulator" / "Simulator.py"

# Everything the extracted helpers need, in dependency order.
_WANTED = (
    "FIXED_PRICE_SCALE",
    "_TF_NS",
    "LoadedDay",
    "_price_to_float",
    "_size_to_int",
    "_bisect_left",
    "_bisect_right",
    "_gapfill_ohlcv",
    "_bars_from_tape",
    "_candles_window",
    "_live_partial_candle",
    "_resolve_effective_ts",
    "_book_at_or_before",
    "_trades_before",
)


def _extract(names: Iterable[str]) -> Dict[str, Any]:
    src = SIMULATOR_PY.read_text(encoding="utf-8")
    tree = ast.parse(src)
    lines = src.splitlines()
    wanted = set(names)
    chunks: list[str] = []

    for node in tree.body:
        target: str | None = None
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            target = node.name
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            target = node.targets[0].id
        if target is None or target not in wanted:
            continue
        segment = "\n".join(lines[node.lineno - 1 : node.end_lineno])
        # Class bodies carry decorators on the preceding line (e.g. @dataclass); include them.
        if getattr(node, "decorator_list", None):
            first_dec = min(d.lineno for d in node.decorator_list)
            segment = "\n".join(lines[first_dec - 1 : node.end_lineno])
        chunks.append(textwrap.dedent(segment))

    ns: Dict[str, Any] = {}
    preamble = (
        "from __future__ import annotations\n"
        "from dataclasses import dataclass\n"
        "from pathlib import Path\n"
        "from typing import Any, Dict, List, Optional, Tuple\n"
        "import numpy as np\n"
    )
    exec(compile(preamble + "\n\n".join(chunks), str(SIMULATOR_PY), "exec"), ns)  # noqa: S102
    missing = wanted - set(ns)
    if missing:
        raise AssertionError(f"could not extract from Simulator.py: {sorted(missing)}")
    return ns


@pytest.fixture(scope="session")
def sim() -> Dict[str, Any]:
    return _extract(_WANTED)
