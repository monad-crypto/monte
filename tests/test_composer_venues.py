"""Market-list source names from the ftl Birdeye helper."""

from __future__ import annotations

import os
import unittest

from monte.composer.venues import clear_cache, discover_pools, venue_of_source


class _Response:
    def __init__(self, body: dict, ok: bool = True) -> None:
        self.ok = ok
        self._body = body

    def json(self) -> dict:
        return self._body


class VenueMapTests(unittest.TestCase):
    def test_source_names_map_onto_quotable_venues(self) -> None:
        self.assertEqual(venue_of_source("Raydium Clamm"), "raydium-clmm")
        self.assertIsNone(venue_of_source("Raydium"))
        self.assertEqual(venue_of_source("Orca Whirlpool"), "orca")
        self.assertEqual(venue_of_source("Meteora DLMM"), "meteora-dlmm")
        self.assertIsNone(venue_of_source("Tesserav"))

    def test_discover_keeps_only_the_asked_pair_and_a_supported_venue(self) -> None:
        clear_cache()
        previous = os.environ.get("BIRDEYE_API_KEY")
        os.environ["BIRDEYE_API_KEY"] = "test-key"
        sol = "So11111111111111111111111111111111111111112"
        usdt = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
        usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
        body = {
            "data": {
                "items": [
                    {
                        "address": "7XawhbbxtsRcQA8KTkHT9f9nc6d69UwqCDh6U5EEbEmX",
                        "source": "Raydium",
                        "liquidity": 9_000_000,
                        "base": {"address": sol},
                        "quote": {"address": usdt},
                    },
                    {
                        "address": "3nMFwZXwY1s1M5s8vYAHqd4wGs4iSxXE4LRoUMMYqEgF",
                        "source": "Raydium Clamm",
                        "liquidity": 800_000,
                        "base": {"address": sol},
                        "quote": {"address": usdt},
                    },
                    {
                        "address": "HRYEjwdo3bZ1TpXKWKcezqiwSV2Ywuh4LxMa2PzoCnG6",
                        "source": "Meteora DLMM",
                        "liquidity": 5_000_000,
                        "base": {"address": sol},
                        "quote": {"address": usdc},
                    },
                ]
            }
        }

        def fetcher(url: str, headers: dict[str, str]) -> _Response:
            self.assertIn(usdt, url)
            self.assertEqual(headers["X-API-KEY"], "test-key")
            return _Response(body)

        try:
            rows = discover_pools(sol, usdt, fetcher)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0].venue, "raydium-clmm")
            self.assertEqual(rows[0].address, "3nMFwZXwY1s1M5s8vYAHqd4wGs4iSxXE4LRoUMMYqEgF")
        finally:
            clear_cache()
            if previous is None:
                os.environ.pop("BIRDEYE_API_KEY", None)
            else:
                os.environ["BIRDEYE_API_KEY"] = previous

    def test_missing_key_returns_no_pools(self) -> None:
        clear_cache()
        previous = os.environ.pop("BIRDEYE_API_KEY", None)
        sol = "So11111111111111111111111111111111111111112"
        usdt = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
        def fetcher(*_args: object, **_kwargs: object) -> object:
            raise AssertionError("fetched")

        try:
            self.assertEqual(discover_pools(sol, usdt, fetcher), [])
        finally:
            if previous is not None:
                os.environ["BIRDEYE_API_KEY"] = previous
