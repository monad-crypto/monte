#!/usr/bin/env python3
"""Write `legacy-market.json` sidecars into market directories; see
src/algo_trading/market_data/market_sidecars.py and
docs/architecture/market-definitions.md
("Older segments: sidecars")."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
sys.path.insert(0, str(SRC))

from algo_trading.market_data.market_sidecars import main


if __name__ == "__main__":
    raise SystemExit(main())
