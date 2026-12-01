from __future__ import annotations

import unittest

from algo_trading.fit_signals import (
    AutoRatioRelativePriceFitSignal,
    CumulativeTradeVolumeFitSignal,
    DepthImbalanceFitSignal,
    EventWeightedEMATradePriceFitSignal,
    FitSignal,
    MicropriceFitSignal,
    MidpointFitSignal,
    PriceForNotionalFitSignal,
    PriceForRestingQuantityFitSignal,
    PriceForSizeFitSignal,
    StaticRatioRelativePriceFitSignal,
    TopOfBookImbalanceFitSignal,
    TradeFlowImbalanceFitSignal,
    VolumeClockedEMATradePriceFitSignal,
)
from algo_trading.signal_families.book import (
    get_depth_imbalance_signals,
    get_midpoint_signal,
    get_pfn_signals,
    get_pfs_signals,
    get_pfrq_signals,
)
from algo_trading.signal_families.relative_price import (
    get_relative_price_signals_auto_ratio,
    get_relative_price_signals_static_ratio,
)
from algo_trading.signal_families.trade_price import (
    get_event_weighted_ema_trade_price_signals,
    get_volume_clocked_ema_trade_price_signals,
)
from algo_trading.signal_families.trade_volume import get_trade_flow_imbalance_signals
from algo_trading.signals import (
    Accumulator,
    BookDepth,
    BookField,
    Cond,
    Constant,
    EMA,
    Expression,
    Hold,
    Invalid,
    Midpoint,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
    TimeClock,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
    VolumeClockedEMA,
    WeightedEMA,
)


class SignalFamiliesTests(unittest.TestCase):
    def test_get_midpoint_signal_returns_named_fit_signal(self) -> None:
        fit_signals = get_midpoint_signal("OKX.MONUSDT")

        self.assert_fit_signal_names(fit_signals, ["midpt_OKX.MONUSDT"])
        self.assertEqual(fit_signals, [MidpointFitSignal("OKX.MONUSDT")])
        self.assertEqual(fit_signals[0].parameters, {"instrument": "OKX.MONUSDT"})
        self.assertTrue(fit_signals[0].price_centered)
        self.assertFalse(fit_signals[0].zero_centered)
        self.assertEqual(fit_signals[0].get_signal(), Midpoint("OKX.MONUSDT"))

    def test_get_pfn_signals_returns_ordered_notional_options(self) -> None:
        fit_signals = get_pfn_signals("OKX.MONUSDT")

        self.assert_fit_signal_names(
            fit_signals,
            [
                "pfn_100_d25_OKX.MONUSDT",
                "pfn_1000_d25_OKX.MONUSDT",
                "pfn_10000_d25_OKX.MONUSDT",
                "pfn_50000_d25_OKX.MONUSDT",
            ],
        )
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                PriceForNotional(
                    "OKX.MONUSDT", notional, invalid_if_out_of_size=False, max_depth_bps=25
                )
                for notional in (100, 1000, 10000, 50000)
            ],
        )
        self.assertTrue(all(signal.price_centered for signal in fit_signals))

    def test_get_pfn_signals_accepts_custom_notional_options(self) -> None:
        fit_signals = get_pfn_signals(
            "OKX.MONUSDT", notionals=[2500, 7500], max_depth_bps=None
        )

        self.assert_fit_signal_names(
            fit_signals,
            [
                "pfn_2500_OKX.MONUSDT",
                "pfn_7500_OKX.MONUSDT",
            ],
        )
        self.assertEqual(
            fit_signals,
            [
                PriceForNotionalFitSignal("OKX.MONUSDT", 2500, max_depth_bps=None),
                PriceForNotionalFitSignal("OKX.MONUSDT", 7500, max_depth_bps=None),
            ],
        )
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                PriceForNotional("OKX.MONUSDT", 2500, invalid_if_out_of_size=False),
                PriceForNotional("OKX.MONUSDT", 7500, invalid_if_out_of_size=False),
            ],
        )
        with self.assertRaisesRegex(ValueError, "notionals"):
            get_pfn_signals("OKX.MONUSDT", notionals=[])
        with self.assertRaisesRegex(ValueError, "notionals"):
            get_pfn_signals("OKX.MONUSDT", notionals=[0])

    def test_book_walk_families_pass_max_depth_bps_to_signals(self) -> None:
        pfn = get_pfn_signals("KURU1.XAUT0USDC", notionals=[1000], max_depth_bps=25)
        pfs = get_pfs_signals(
            "KURU1.XAUT0USDC", quantities=[0.3], metric="bid", max_depth_bps=25
        )

        self.assert_fit_signal_names(pfn, ["pfn_1000_d25_KURU1.XAUT0USDC"])
        self.assert_fit_signal_names(pfs, ["pfs_bid_0.3_d25_KURU1.XAUT0USDC"])
        self.assertEqual(
            self.concrete_signals(pfn + pfs),
            [
                PriceForNotional(
                    "KURU1.XAUT0USDC",
                    1000,
                    invalid_if_out_of_size=False,
                    max_depth_bps=25,
                ),
                PriceForSize(
                    "KURU1.XAUT0USDC",
                    0.3,
                    metric="bid",
                    invalid_if_out_of_size=False,
                    max_depth_bps=25,
                ),
            ],
        )
        self.assertEqual(pfn[0].get_signal().to_json()["max_depth_bps"], 25)
        self.assertEqual(PriceForNotionalFitSignal("KURU1.XAUT0USDC", 1000), pfn[0])
        # Unset depth keeps the original params, so existing signal ids are stable.
        unbounded = PriceForNotional("KURU1.XAUT0USDC", 1000, invalid_if_out_of_size=False)
        self.assertNotIn("max_depth_bps", unbounded.to_json())
        self.assertIsNone(unbounded.max_depth_bps)
        float_bps = get_pfn_signals("KURU1.XAUT0USDC", notionals=[1000], max_depth_bps=25.0)
        self.assert_fit_signal_names(float_bps, ["pfn_1000_d25_KURU1.XAUT0USDC"])
        self.assertEqual(float_bps[0].get_signal().id, pfn[0].get_signal().id)
        with self.assertRaisesRegex(ValueError, "max_depth_bps"):
            PriceForNotional("KURU1.XAUT0USDC", 1000, max_depth_bps=-1)
        with self.assertRaisesRegex(ValueError, "max_depth_bps"):
            PriceForSize("KURU1.XAUT0USDC", 1, max_depth_bps=True)

    def test_get_pfs_signals_accepts_custom_quantity_options(self) -> None:
        fit_signals = get_pfs_signals(
            "OKX.MONUSDT",
            quantities=[25, 75],
            metric="ask",
        )

        self.assert_fit_signal_names(
            fit_signals,
            [
                "pfs_ask_25_d25_OKX.MONUSDT",
                "pfs_ask_75_d25_OKX.MONUSDT",
            ],
        )
        self.assertEqual(
            fit_signals,
            [
                PriceForSizeFitSignal("OKX.MONUSDT", 25, metric="ask", max_depth_bps=25),
                PriceForSizeFitSignal("OKX.MONUSDT", 75, metric="ask", max_depth_bps=25),
            ],
        )
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                PriceForSize(
                    "OKX.MONUSDT",
                    25,
                    metric="ask",
                    invalid_if_out_of_size=False,
                    max_depth_bps=25,
                ),
                PriceForSize(
                    "OKX.MONUSDT",
                    75,
                    metric="ask",
                    invalid_if_out_of_size=False,
                    max_depth_bps=25,
                ),
            ],
        )
        self.assertEqual(
            get_pfs_signals("OKX.MONUSDT", quantities=[25], max_depth_bps=None),
            [PriceForSizeFitSignal("OKX.MONUSDT", 25, max_depth_bps=None)],
        )
        self.assertEqual(
            PriceForSizeFitSignal("OKX.MONUSDT", 25, metric="ask"), fit_signals[0]
        )
        self.assertTrue(all(signal.price_centered for signal in fit_signals))
        with self.assertRaisesRegex(ValueError, "quantities"):
            get_pfs_signals("OKX.MONUSDT", quantities=[])
        with self.assertRaisesRegex(ValueError, "quantities"):
            get_pfs_signals("OKX.MONUSDT", quantities=[0])

    def test_get_pfrq_signals_returns_ordered_metric_options(self) -> None:
        fit_signals = get_pfrq_signals(
            "OKX.MONUSDT",
            max_depth_bps=25,
            max_levels=3,
            metric="ask",
        )

        self.assert_fit_signal_names(
            fit_signals,
            [
                "pfrq_ask_l1_d25_OKX.MONUSDT",
                "pfrq_ask_l2_d25_OKX.MONUSDT",
                "pfrq_ask_l3_d25_OKX.MONUSDT",
            ],
        )
        self.assertEqual(
            fit_signals[0],
            PriceForRestingQuantityFitSignal(
                "OKX.MONUSDT",
                max_depth_bps=25,
                levels=1,
                metric="ask",
            ),
        )
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                PriceForRestingQuantity(
                    "OKX.MONUSDT",
                    max_depth_bps=25,
                    metric="ask",
                    levels=1,
                ),
                PriceForRestingQuantity(
                    "OKX.MONUSDT",
                    max_depth_bps=25,
                    metric="ask",
                    levels=2,
                ),
                PriceForRestingQuantity(
                    "OKX.MONUSDT",
                    max_depth_bps=25,
                    metric="ask",
                    levels=3,
                ),
            ],
        )
        with self.assertRaisesRegex(ValueError, "max_levels"):
            get_pfrq_signals("OKX.MONUSDT", max_depth_bps=25, max_levels=0)

    def test_get_event_weighted_ema_trade_price_signals_returns_average_price_signals(
        self,
    ) -> None:
        fit_signals = get_event_weighted_ema_trade_price_signals(
            "BINANCE.MONUSDTP",
            lengths=[5, 20],
        )

        trade_price = TradeAttrImpulse("BINANCE.MONUSDTP", "price")
        trade_quantity = TradeAttrImpulse("BINANCE.MONUSDTP", "quantity")
        trade_clock = Expression("s0 != 0", [trade_quantity])
        expected = [
            WeightedEMA(
                input=trade_price,
                weight=trade_quantity,
                clock=trade_clock,
                length=Constant(5),
            ),
            WeightedEMA(
                input=trade_price,
                weight=trade_quantity,
                clock=trade_clock,
                length=Constant(20),
            ),
        ]

        self.assert_fit_signal_names(
            fit_signals,
            [
                "trade_ew_vwap_l5_BINANCE.MONUSDTP",
                "trade_ew_vwap_l20_BINANCE.MONUSDTP",
            ],
        )
        self.assertEqual(
            fit_signals,
            [
                EventWeightedEMATradePriceFitSignal("BINANCE.MONUSDTP", 5),
                EventWeightedEMATradePriceFitSignal("BINANCE.MONUSDTP", 20),
            ],
        )
        self.assertEqual(self.concrete_signals(fit_signals), expected)
        self.assertEqual(expected[0].required_instruments, {"BINANCE.MONUSDTP"})
        with self.assertRaisesRegex(ValueError, "lengths"):
            get_event_weighted_ema_trade_price_signals(
                "BINANCE.MONUSDTP",
                lengths=[],
            )
        with self.assertRaisesRegex(ValueError, "lengths"):
            get_event_weighted_ema_trade_price_signals(
                "BINANCE.MONUSDTP",
                lengths=[0],
            )

    def test_get_volume_clocked_ema_trade_price_signals_returns_average_price_signals(
        self,
    ) -> None:
        fit_signals = get_volume_clocked_ema_trade_price_signals(
            "BINANCE.MONUSDTP",
            half_lives=[1000, 10000],
        )

        trade_price = TradeAttrImpulse("BINANCE.MONUSDTP", "price")
        trade_quantity = TradeAttrImpulse("BINANCE.MONUSDTP", "quantity")
        expected = [
            VolumeClockedEMA(
                input=trade_price,
                weight=trade_quantity,
                half_life=Constant(1000),
            ),
            VolumeClockedEMA(
                input=trade_price,
                weight=trade_quantity,
                half_life=Constant(10000),
            ),
        ]

        self.assert_fit_signal_names(
            fit_signals,
            [
                "trade_volume_clocked_ema_hl1000_BINANCE.MONUSDTP",
                "trade_volume_clocked_ema_hl10000_BINANCE.MONUSDTP",
            ],
        )
        self.assertEqual(
            fit_signals[0],
            VolumeClockedEMATradePriceFitSignal("BINANCE.MONUSDTP", 1000),
        )
        self.assertEqual(self.concrete_signals(fit_signals), expected)
        self.assertEqual(expected[0].required_instruments, {"BINANCE.MONUSDTP"})
        with self.assertRaisesRegex(ValueError, "half_lives"):
            get_volume_clocked_ema_trade_price_signals(
                "BINANCE.MONUSDTP",
                half_lives=[],
            )
        with self.assertRaisesRegex(ValueError, "half_lives"):
            get_volume_clocked_ema_trade_price_signals(
                "BINANCE.MONUSDTP",
                half_lives=[0],
            )

    def test_cumulative_trade_volume_fit_signal_returns_monotonic_volume_recipe(
        self,
    ) -> None:
        fit_signal = CumulativeTradeVolumeFitSignal("BINANCE.MONUSDTP")
        packet_quantity = TradePacketAccumulatorImpulse("BINANCE.MONUSDTP", "quantity")
        expected = Accumulator(
            input_signal=packet_quantity,
            snap_signal=packet_quantity,
        )

        self.assertEqual(fit_signal.name, "trade_cumulative_volume_BINANCE.MONUSDTP")
        self.assertEqual(fit_signal.parameters, {"instrument": "BINANCE.MONUSDTP"})
        self.assertFalse(fit_signal.price_centered)
        self.assertTrue(fit_signal.zero_centered)
        self.assertEqual(fit_signal.get_signal(), expected)
        self.assertEqual(expected.required_instruments, {"BINANCE.MONUSDTP"})

    @staticmethod
    def top_of_book_guard(instrument: str, signal: Expression) -> Cond:
        fields = [
            BookField(instrument, "bid", "price"),
            BookField(instrument, "bid", "quantity"),
            BookField(instrument, "ask", "quantity"),
            BookField(instrument, "ask", "price"),
        ]
        return Cond(
            Expression("(min(s0, s1, s2, s3) > 0) * (s3 >= s0)", fields),
            signal,
            Invalid(),
        )

    def test_top_of_book_imbalance_fit_signal_is_zero_centered_quantity_ratio(
        self,
    ) -> None:
        fit_signal = TopOfBookImbalanceFitSignal("OKX.MONUSDT")

        self.assertEqual(fit_signal.name, "top_imbalance_OKX.MONUSDT")
        self.assertEqual(fit_signal.parameters, {"instrument": "OKX.MONUSDT"})
        self.assertFalse(fit_signal.price_centered)
        self.assertEqual(
            fit_signal.get_signal(),
            self.top_of_book_guard(
                "OKX.MONUSDT",
                Expression(
                    "(s0 - s1) / (s0 + s1)",
                    [
                        BookField("OKX.MONUSDT", "bid", "quantity"),
                        BookField("OKX.MONUSDT", "ask", "quantity"),
                    ],
                ),
            ),
        )

    def test_microprice_fit_signal_is_invalid_when_crossed(self) -> None:
        fit_signal = MicropriceFitSignal("OKX.MONUSDT")
        bid = BookField("OKX.MONUSDT", "bid", "price")
        bid_quantity = BookField("OKX.MONUSDT", "bid", "quantity")
        ask_quantity = BookField("OKX.MONUSDT", "ask", "quantity")
        ask = BookField("OKX.MONUSDT", "ask", "price")

        self.assertEqual(fit_signal.name, "microprice_OKX.MONUSDT")
        self.assertTrue(fit_signal.price_centered)
        self.assertEqual(
            fit_signal.get_signal(),
            self.top_of_book_guard(
                "OKX.MONUSDT",
                Expression(
                    "(s0 * s2 + s3 * s1) / (s1 + s2)",
                    [bid, bid_quantity, ask_quantity, ask],
                ),
            ),
        )

    def test_get_depth_imbalance_signals_returns_one_book_depth_ratio_per_depth(
        self,
    ) -> None:
        fit_signals = get_depth_imbalance_signals("OKX.MONUSDT")

        self.assert_fit_signal_names(
            fit_signals,
            [
                "depth_imbalance_d10_OKX.MONUSDT",
                "depth_imbalance_d25_OKX.MONUSDT",
                "depth_imbalance_d50_OKX.MONUSDT",
            ],
        )
        self.assertEqual(fit_signals[1], DepthImbalanceFitSignal("OKX.MONUSDT"))
        self.assertFalse(fit_signals[0].price_centered)
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                Expression(
                    "(s0 - s1) / (s0 + s1)",
                    [
                        BookDepth("OKX.MONUSDT", "bid", depth),
                        BookDepth("OKX.MONUSDT", "ask", depth),
                    ],
                )
                for depth in (10, 25, 50)
            ],
        )
        notional = get_depth_imbalance_signals(
            "OKX.MONUSDT", depths_bps=[0, 2.5], unit="notional"
        )
        self.assert_fit_signal_names(
            notional,
            [
                "depth_imbalance_notional_d0_OKX.MONUSDT",
                "depth_imbalance_notional_d2.5_OKX.MONUSDT",
            ],
        )
        self.assertEqual(
            notional[0].get_signal().params["signals"][0],
            BookDepth("OKX.MONUSDT", "bid", 0, "notional"),
        )
        for bad in ([], [-1], [True]):
            with self.assertRaisesRegex(ValueError, "depths_bps"):
                get_depth_imbalance_signals("OKX.MONUSDT", depths_bps=bad)
        with self.assertRaisesRegex(ValueError, "unit"):
            get_depth_imbalance_signals("OKX.MONUSDT", unit="shares")
        # Built directly, it fails before a name is formed from bad values.
        with self.assertRaisesRegex(ValueError, "unit"):
            DepthImbalanceFitSignal("OKX.MONUSDT", unit="shares")
        with self.assertRaisesRegex(ValueError, "max_depth_bps"):
            DepthImbalanceFitSignal("OKX.MONUSDT", max_depth_bps=-5)

    def test_book_depth_validates_and_normalizes_its_params(self) -> None:
        self.assertEqual(
            BookDepth("OKX.MONUSDT", "bid", 25.0).id,
            BookDepth("OKX.MONUSDT", "bid", 25).id,
        )
        self.assertEqual(
            BookDepth("OKX.MONUSDT", "bid", 25).params["unit"], "quantity"
        )
        self.assertEqual(
            BookDepth("OKX.MONUSDT", "ask", 25).required_instruments, {"OKX.MONUSDT"}
        )
        with self.assertRaisesRegex(ValueError, "side"):
            BookDepth("OKX.MONUSDT", "mid", 25)
        with self.assertRaisesRegex(ValueError, "max_depth_bps"):
            BookDepth("OKX.MONUSDT", "bid", -1)
        with self.assertRaisesRegex(ValueError, "unit"):
            BookDepth("OKX.MONUSDT", "bid", 25, "shares")

    def test_get_trade_flow_imbalance_signals_returns_volume_clocked_side_average(
        self,
    ) -> None:
        fit_signals = get_trade_flow_imbalance_signals(
            "BINANCE.MONUSDTP",
            half_lives=[1000, 10000],
        )

        self.assert_fit_signal_names(
            fit_signals,
            [
                "trade_flow_imbalance_hl1000_BINANCE.MONUSDTP",
                "trade_flow_imbalance_hl10000_BINANCE.MONUSDTP",
            ],
        )
        self.assertEqual(
            fit_signals[0], TradeFlowImbalanceFitSignal("BINANCE.MONUSDTP", 1000)
        )
        self.assertFalse(fit_signals[0].price_centered)
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                VolumeClockedEMA(
                    input=TradeAttrImpulse("BINANCE.MONUSDTP", "side"),
                    weight=TradeAttrImpulse("BINANCE.MONUSDTP", "quantity"),
                    half_life=Constant(half_life),
                    bias_corrected=True,
                )
                for half_life in (1000, 10000)
            ],
        )
        # 1000.0 and 1000 name the same signal.
        self.assertEqual(
            get_trade_flow_imbalance_signals("BINANCE.MONUSDTP", [1000.0])[0].name,
            fit_signals[0].name,
        )
        with self.assertRaisesRegex(ValueError, "half_lives"):
            get_trade_flow_imbalance_signals("BINANCE.MONUSDTP", half_lives=[0])

    def test_get_relative_price_signals_auto_ratio_returns_adjusted_relative_price_signal(
        self,
    ) -> None:
        fit_signals = get_relative_price_signals_auto_ratio(
            instrument="BINANCE.MONUSDTP",
            ref_instrument="OKX.MONUSDT",
            traded_size=[1000, 2000],
            ref_size=[5000],
            ema_length=[5, 10],
            ema_length_benchmark=15,
        )

        self.assert_fit_signal_names(
            fit_signals,
            [
                "rel_px_auto_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_b15_d25",
                "rel_px_auto_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema10_b15_d25",
                "rel_px_auto_BINANCE.MONUSDTP_2000_vs_OKX.MONUSDT_5000_ema5_b15_d25",
                "rel_px_auto_BINANCE.MONUSDTP_2000_vs_OKX.MONUSDT_5000_ema10_b15_d25",
            ],
        )
        self.assertEqual(
            fit_signals[0],
            AutoRatioRelativePriceFitSignal(
                "BINANCE.MONUSDTP",
                "OKX.MONUSDT",
                1000,
                5000,
                5,
                ema_length_benchmark=15,
            ),
        )
        self.assertEqual(
            self.concrete_signals(fit_signals),
            [
                self.expected_auto_ratio_signal(1000, 5),
                self.expected_auto_ratio_signal(1000, 10),
                self.expected_auto_ratio_signal(2000, 5),
                self.expected_auto_ratio_signal(2000, 10),
            ],
        )
        relative_price = fit_signals[0].get_signal()
        self.assertTrue(fit_signals[0].price_centered)
        self.assertEqual(
            relative_price.required_instruments,
            {"BINANCE.MONUSDTP", "OKX.MONUSDT"},
        )
        with self.assertRaisesRegex(ValueError, "traded_size"):
            get_relative_price_signals_auto_ratio(
                "BINANCE.MONUSDTP",
                "OKX.MONUSDT",
                [0],
                [5000],
                [5],
            )

    def test_get_relative_price_signals_static_ratio_uses_constant_ratio(
        self,
    ) -> None:
        fit_signals = get_relative_price_signals_static_ratio(
            instrument="BINANCE.MONUSDTP",
            ref_instrument="OKX.MONUSDT",
            traded_size=[1000],
            ref_size=[5000],
            ema_length=[5],
        )

        relative_price = self.expected_static_ratio_signal(1000, 5)
        self.assert_fit_signal_names(
            fit_signals,
            ["rel_px_fixed_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_ratio1_d25"],
        )
        self.assertEqual(
            fit_signals,
            [
                StaticRatioRelativePriceFitSignal(
                    "BINANCE.MONUSDTP",
                    "OKX.MONUSDT",
                    1000,
                    5000,
                    5,
                )
            ],
        )
        self.assertEqual(self.concrete_signals(fit_signals), [relative_price])
        self.assertEqual(
            fit_signals[0].parameters["ratio"],
            1,
        )
        self.assertEqual(
            relative_price.required_instruments,
            {"BINANCE.MONUSDTP", "OKX.MONUSDT"},
        )
        custom_ratio_signals = get_relative_price_signals_static_ratio(
            "BINANCE.MONUSDTP",
            "OKX.MONUSDT",
            [1000],
            [5000],
            [5],
            ratio=2,
        )
        self.assert_fit_signal_names(
            custom_ratio_signals,
            ["rel_px_fixed_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_ratio2_d25"],
        )
        with self.assertRaisesRegex(ValueError, "ratio"):
            get_relative_price_signals_static_ratio(
                "BINANCE.MONUSDTP",
                "OKX.MONUSDT",
                [1000],
                [5000],
                [5],
                ratio=True,
            )

    def test_get_relative_price_signals_accepts_tuple_options(self) -> None:
        fit_signals = get_relative_price_signals_static_ratio(
            instrument="BINANCE.MONUSDTP",
            ref_instrument="OKX.MONUSDT",
            traded_size=(1000,),
            ref_size=(5000,),
            ema_length=(5,),
        )

        self.assert_fit_signal_names(
            fit_signals,
            ["rel_px_fixed_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_ratio1_d25"],
        )

    def test_relative_price_families_pass_max_depth_bps_to_both_walks(self) -> None:
        static = get_relative_price_signals_static_ratio(
            "BINANCE.MONUSDTP", "OKX.MONUSDT", [1000], [5000], [5], max_depth_bps=None
        )
        auto = get_relative_price_signals_auto_ratio(
            "BINANCE.MONUSDTP",
            "OKX.MONUSDT",
            [1000],
            [5000],
            [5],
            ema_length_benchmark=15,
            max_depth_bps=50.0,
        )

        self.assert_fit_signal_names(
            static + auto,
            [
                "rel_px_fixed_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_ratio1",
                "rel_px_auto_BINANCE.MONUSDTP_1000_vs_OKX.MONUSDT_5000_ema5_b15_d50",
            ],
        )
        self.assertEqual(
            self.concrete_signals(static + auto),
            [
                self.expected_static_ratio_signal(1000, 5, max_depth_bps=None),
                self.expected_auto_ratio_signal(1000, 5, max_depth_bps=50),
            ],
        )

    def expected_static_ratio_signal(
        self,
        traded_size: int,
        ema_length: int,
        max_depth_bps: int | None = 25,
    ) -> Expression:
        clock = TimeClock(0.5)
        short_length = Constant(ema_length)
        ref_price = PriceForNotional(
            "OKX.MONUSDT",
            5000,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        ref_short = EMA(input=ref_price, clock=clock, length=short_length)
        trade_price = PriceForNotional(
            "BINANCE.MONUSDTP",
            traded_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        trade_short = EMA(input=trade_price, clock=clock, length=short_length)
        return Expression(
            "s0 + s1 * (s2 - s3)",
            [trade_short, Constant(1), ref_price, ref_short],
        )

    def expected_auto_ratio_signal(
        self,
        traded_size: int,
        ema_length: int,
        max_depth_bps: int | None = 25,
    ) -> Expression:
        clock = TimeClock(0.5)
        short_length = Constant(ema_length)
        long_length = Constant(ema_length + 15)
        ref_price = PriceForNotional(
            "OKX.MONUSDT",
            5000,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        ref_short = EMA(input=ref_price, clock=clock, length=short_length)
        ref_long = EMA(input=ref_price, clock=clock, length=long_length)
        ref_delta = Expression("s0 - s1", [ref_short, ref_long])
        trade_price = PriceForNotional(
            "BINANCE.MONUSDTP",
            traded_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        trade_short = EMA(input=trade_price, clock=clock, length=short_length)
        trade_long = EMA(input=trade_price, clock=clock, length=long_length)
        trade_delta = Expression("s0 - s1", [trade_short, trade_long])
        ratio = Expression("s0 / s1", [trade_delta, ref_delta])
        safe_ratio_update = Expression("abs(s0) > s1", [ref_delta, Constant(0.00001)])
        safe_ratio = Hold(ratio, safe_ratio_update)
        return Expression(
            "s0 + s1 * (s2 - s3)",
            [trade_short, safe_ratio, ref_price, ref_short],
        )

    def assert_fit_signal_names(
        self,
        fit_signals: list[FitSignal],
        expected_names: list[str],
    ) -> None:
        self.assertIsInstance(fit_signals, list)
        self.assertTrue(all(isinstance(signal, FitSignal) for signal in fit_signals))
        self.assertEqual([signal.name for signal in fit_signals], expected_names)

    def concrete_signals(self, fit_signals: list[FitSignal]) -> list[object]:
        return [fit_signal.get_signal() for fit_signal in fit_signals]


if __name__ == "__main__":
    unittest.main()
