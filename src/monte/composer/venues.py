"""Map a market-list source name onto a venue the router can quote.

Ported from ``venueOfSource`` and the pair filter in
``~/ftl/server/src/solana/birdeye-markets.ts`` (untracked on the 2026-12-09
export; remote https://github.com/staccDOTsol/ftl, branch ``main`` at
``46709ec``, 2026-10-20). The API key is read from ``BIRDEYE_API_KEY`` and
is never stored here.

The original also appended a canonical pool derived by the pump swap SDK.
That import is not in this tree, so that candidate is not produced.
"""

from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass
from typing import Any, Callable

_ADDRESS = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
_BIRDEYE = "https://public-api.birdeye.so/defi/v2/markets"
_TTL_MS = 60_000
_MISS_MS = 15_000
_WSOL = "So11111111111111111111111111111111111111112"
_QUOTES = {
    _WSOL,
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
}

Fetcher = Callable[..., Any]


@dataclass(frozen=True)
class Pool:
    address: str
    venue: str
    mint_a: str
    mint_b: str
    liq_events: int


_cache: dict[str, tuple[float, tuple[Pool, ...]]] = {}


def clear_cache() -> None:
    _cache.clear()


def venue_of_source(source: str) -> str | None:
    """Birdeye ``source`` to a venue this process can quote. Unknown sources are dropped."""

    text = source.strip().lower()
    if "clamm" in text or "clmm" in text:
        return "raydium-clmm"
    if "cpmm" in text or "cp swap" in text:
        return "raydium-cpmm"
    if "whirlpool" in text or text == "orca":
        return "orca"
    if "dlmm" in text:
        return "meteora-dlmm"
    if "damm v2" in text or "damm-v2" in text:
        return "meteora-damm-v2"
    if "pumpswap" in text or "pump amm" in text or "pump.fun amm" in text:
        return "pumpswap"
    return None


def _mint_of(side: object) -> str | None:
    if not isinstance(side, dict):
        return None
    address = side.get("address")
    if isinstance(address, str) and _ADDRESS.fullmatch(address):
        return address
    return None


def _pair_id(input_mint: str, output_mint: str) -> str:
    return f"{input_mint}:{output_mint}" if input_mint < output_mint else f"{output_mint}:{input_mint}"


def _asked_mint(input_mint: str, output_mint: str) -> str:
    input_is_quote = input_mint in _QUOTES
    output_is_quote = output_mint in _QUOTES
    if input_is_quote and not output_is_quote:
        return output_mint
    if output_is_quote and not input_is_quote:
        return input_mint
    if input_mint == _WSOL:
        return output_mint
    return input_mint


def discover_pools(
    input_mint: str,
    output_mint: str,
    fetcher: Fetcher | None = None,
    *,
    api_key: str | None = None,
    now_ms: Callable[[], float] | None = None,
) -> list[Pool]:
    """Deepest supported pools for this exact pair.

    ``fetcher`` is called like ``fetch(url, headers=...)`` and must return an
    object with ``ok`` and ``json()``. When no key is configured the list is
    empty: the canonical pool candidate from the original file is not built here.
    """

    if fetcher is None:
        fetcher = _default_fetcher
    key = (api_key if api_key is not None else os.environ.get("BIRDEYE_API_KEY", "")).strip()
    if not _ADDRESS.fullmatch(input_mint) or not _ADDRESS.fullmatch(output_mint) or input_mint == output_mint:
        return []
    if not key:
        return []
    clock = now_ms or (lambda: time.time() * 1000)
    pair = _pair_id(input_mint, output_mint)
    now = clock()
    cached = _cache.get(pair)
    if cached is not None and now - cached[0] < (_TTL_MS if cached[1] else _MISS_MS):
        return list(cached[1])
    rows: list[Pool] = []
    asked = _asked_mint(input_mint, output_mint)
    url = f"{_BIRDEYE}?address={asked}&sort_by=liquidity&sort_type=desc&offset=0&limit=20"
    try:
        response = fetcher(
            url,
            headers={"X-API-KEY": key, "x-chain": "solana", "accept": "application/json"},
        )
        if getattr(response, "ok", False):
            body = response.json()
            items = []
            if isinstance(body, dict):
                data = body.get("data")
                if isinstance(data, dict) and isinstance(data.get("items"), list):
                    items = data["items"]
            found: list[Pool] = []
            for item in items:
                if not isinstance(item, dict):
                    continue
                address = item.get("address")
                source = item.get("source")
                venue = venue_of_source(source) if isinstance(source, str) else None
                mint_a = _mint_of(item.get("base"))
                mint_b = _mint_of(item.get("quote"))
                if not (isinstance(address, str) and _ADDRESS.fullmatch(address) and venue and mint_a and mint_b):
                    continue
                if not (
                    (mint_a == input_mint and mint_b == output_mint)
                    or (mint_a == output_mint and mint_b == input_mint)
                ):
                    continue
                liquidity = item.get("liquidity")
                liq = liquidity if isinstance(liquidity, (int, float)) and liquidity == liquidity else 0
                found.append(
                    Pool(
                        address=address,
                        venue=venue,
                        mint_a=mint_a,
                        mint_b=mint_b,
                        liq_events=max(1, round(liq)),
                    )
                )
            found.sort(key=lambda pool: pool.liq_events, reverse=True)
            rows = found[:3]
    except Exception:
        rows = []
    _cache[pair] = (now, tuple(rows))
    if len(_cache) > 400:
        for cached_id, (at, _rows) in list(_cache.items()):
            if now - at > _TTL_MS:
                del _cache[cached_id]
    return rows


def _default_fetcher(url: str, headers: dict[str, str]) -> Any:
    import json
    from urllib.request import Request, urlopen

    request = Request(url, headers=headers)
    with urlopen(request, timeout=4) as response:  # noqa: S310 — caller-supplied market-list URL
        raw = response.read()
        status = getattr(response, "status", 200)

        class _Response:
            ok = 200 <= status < 300

            @staticmethod
            def json() -> Any:
                return json.loads(raw)

        return _Response()
