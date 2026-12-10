"""Reference DAG identity and exact robust median rules."""
import statistics
import unittest
from monte.signals import Constant, Expression
from monte.strategy.references import basis_adjusted_reference, compile_references


class MarketMakingReferenceTests(unittest.TestCase):
    def test_compiler_preserves_native_ids_and_deduplicates_shared_children(self):
        left=Constant(100); right=Expression('s0+1',[left]); root=Expression('s0+s1',[left,right])
        configs,ids=compile_references({'root':root,'right':right})
        self.assertEqual(ids['root'],root.id)
        self.assertEqual(configs,[s.to_json() for s in root.closure()])
        self.assertEqual(len(configs),3)

    def test_rank_rule_handles_even_odd_ties_and_excluded_points(self):
        # Independent mathematical check of the expression's middle-rank rule.
        for values,flags in [([1,2,100],[1,1,1]),([1,2,3,100],[1,1,1,1]),([1,1,1,9],[1,1,1,0]),([0,5,0,9],[0,1,0,1])]:
            selected=[];count=sum(flags)
            for i,value in enumerate(values):
                rank=sum(bool(flags[j]) and (other<value or (other==value and j<i)) for j,other in enumerate(values) if j!=i)
                if flags[i] and count-2<=2*rank<=count:selected.append(value)
            self.assertEqual(sum(selected)/len(selected),statistics.median(v for v,f in zip(values,flags) if f))

    def test_wrong_venue_and_unconverted_krw_are_rejected(self):
        with self.assertRaises(ValueError):
            basis_adjusted_reference('HYPERLIQUID.BTCUSDCP',{'UPBIT':['UPBIT.BTCKRW']},min_venues=1)
        with self.assertRaises(ValueError):
            basis_adjusted_reference('HYPERLIQUID.BTCUSDCP',{'BINANCE':['BYBIT.BTCUSDTP']},min_venues=1)
