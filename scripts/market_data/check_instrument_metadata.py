#!/usr/bin/env python3
"""Read-only check of configured instruments against current exchange metadata."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from algo_trading.market_data.instrument_metadata_check import main

if __name__ == '__main__':
    raise SystemExit(main())
