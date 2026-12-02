import math
import unittest

import benchstats as bs

L = math.log


class ClassifyTest(unittest.TestCase):
    def test_margins_without_target(self):
        self.assertEqual(bs.classify(L(1.06), L(1.3)), "WIN")
        self.assertIsNone(bs.classify(L(1.04), L(1.3)))  # lower bound inside the margin
        self.assertEqual(bs.classify(L(0.5), L(0.94)), "LOSS")
        self.assertIsNone(bs.classify(L(0.5), L(0.96)))
        self.assertEqual(bs.classify(L(0.96), L(1.04)), "TIE")
        self.assertIsNone(bs.classify(L(0.94), L(1.04)))
        self.assertEqual(bs.classify(L(0.94), L(1.04), final=True), "UNRESOLVED")

    def test_wide_margin_target(self):
        self.assertEqual(bs.classify(L(1.11), L(1.5), target=1.10), "WIN")
        self.assertIsNone(bs.classify(L(1.06), L(1.5), target=1.10))  # a 1.05 win is not a wide win
        self.assertEqual(bs.classify(L(0.97), L(1.08), target=1.10), "BELOW-TARGET")
        self.assertEqual(bs.classify(L(0.80), L(0.90), target=1.10), "LOSS")  # LOSS is still LOSS
        self.assertEqual(bs.classify(L(0.97), L(1.2), target=1.10, final=True), "UNRESOLVED")


class PairedTest(unittest.TestCase):
    def test_t_table_only_at_looks(self):
        self.assertEqual(bs.t_quantile(4, "98.33"), 4.857)
        self.assertEqual(bs.t_quantile(8, "98.33"), 3.128)
        self.assertEqual(bs.t_quantile(16, "95"), 2.131)
        with self.assertRaises(ValueError):
            bs.t_quantile(6, "95")

    def test_interval(self):
        pairs = [(110, 100), (120, 100), (100, 100), (130, 100)]
        d, lo, hi = bs.paired_interval(pairs, "95")
        diffs = [L(1.1), L(1.2), 0.0, L(1.3)]
        m = sum(diffs) / 4
        s = math.sqrt(sum((x - m) ** 2 for x in diffs) / 3)
        self.assertAlmostEqual(d, m)
        self.assertAlmostEqual(hi - d, 3.182 * s / 2)
        self.assertAlmostEqual(d - lo, 3.182 * s / 2)

    def test_direction(self):
        fast = [(200, 100), (210, 100), (190, 100), (205, 100)]
        self.assertEqual(bs.paired_verdict(fast, True, "98.33")["verdict"], "WIN")
        # the same numbers as latency (lower is better) are a LOSS
        self.assertEqual(bs.paired_verdict(fast, False, "98.33")["verdict"], "LOSS")
        v = bs.paired_verdict(fast, True, "98.33")
        self.assertAlmostEqual(v["ratio"], math.exp(sum(L(a / b) for a, b in fast) / 4))
        self.assertLess(v["ci"][0], v["ratio"])
        self.assertGreater(v["ci"][1], v["ratio"])

    def test_noisy_is_undecided(self):
        noisy = [(150, 100), (80, 100), (140, 100), (90, 100)]
        self.assertIsNone(bs.paired_verdict(noisy, True, "98.33")["verdict"])
        self.assertEqual(bs.paired_verdict(noisy, True, "98.33", final=True)["verdict"], "UNRESOLVED")


class ScreenTest(unittest.TestCase):
    def test_replicate_variance(self):
        reps = [(110, 100), (100, 120)]
        r = [L(1.1), L(100 / 120)]
        self.assertAlmostEqual(bs.replicate_variance(reps), sum(x * x for x in r) / 4)
        self.assertIsNone(bs.replicate_variance([]))

    def test_noise_takes_larger_of_run_and_stored(self):
        n = bs.screen_noise([(110, 100)], [], {"sq": 0.5, "rmq": 0.0001})
        self.assertEqual(n["sq"], 0.5)
        self.assertEqual(n["rmq"], 0.0001)
        n = bs.screen_noise([(150, 100)], [], {"sq": 0.0001})
        self.assertAlmostEqual(n["sq"], L(1.5) ** 2 / 2)
        self.assertEqual(n["rmq"], bs.DEFAULT_NOISE_VAR)

    def test_verdict(self):
        nz = {"sq": 0.01, "rmq": 0.01}
        v = bs.screen_verdict([200, 200], [100, 100], nz, True)
        self.assertAlmostEqual(v["ratio"], 2.0)
        h = 2.0 * math.sqrt(0.01 / 2 + 0.01 / 2)
        self.assertAlmostEqual(v["ci"][1], math.exp(L(2) + h))
        self.assertEqual(v["verdict"], "WIN")
        self.assertEqual(bs.screen_verdict([101, 101], [100, 100], nz, True)["verdict"], "UNCLEAR")
        self.assertEqual(bs.screen_verdict([50], [100], nz, True)["verdict"], "LOSS")
        self.assertEqual(bs.screen_verdict([50], [100], nz, False)["verdict"], "WIN")


class HistTest(unittest.TestCase):
    def test_merge_and_percentile(self):
        h = bs.merge_hist([[[10, 98], [20, 1]], [[20, 0], [500, 1]]])
        self.assertEqual(h, [[10, 98], [20, 1], [500, 1]])
        self.assertEqual(bs.percentile(h, 50), 10)
        self.assertEqual(bs.percentile(h, 99), 20)  # rank 99 of 100
        self.assertEqual(bs.percentile(h, 99.5), 500)  # rank 100
        self.assertIsNone(bs.percentile([], 99))

    def test_pooled_bootstrap(self):
        sq = [[[1000, 99], [2000, 1]]] * 4
        rmq = [[[1000, 90], [10000, 10]]] * 4
        v = bs.pooled_percentile_verdict(sq, rmq, 99, "98.33")
        self.assertAlmostEqual(v["ratio"], 0.1)  # p99 1000 us vs 10000 us
        self.assertEqual(v["verdict"], "WIN")  # lower latency
        v = bs.pooled_percentile_verdict(rmq, sq, 99, "98.33")
        self.assertEqual(v["verdict"], "LOSS")
        self.assertIsNone(bs.pooled_percentile_verdict([[]], rmq, 99, "95"))


class ChecksTest(unittest.TestCase):
    def test_lag_growth(self):
        self.assertAlmostEqual(bs.lag_growth(100, 1100, 10000), 0.1)
        self.assertIsNone(bs.lag_growth(0, 0, 0))

    def test_warmup_gap(self):
        series = [5, 80, 100, 100, 100, 100, 7]
        self.assertAlmostEqual(bs.warmup_gap(series, 1, 4), 80 / 100 - 1)
        self.assertIsNone(bs.warmup_gap([1, 2], 1, 4))

    def test_keeps_up(self):
        self.assertTrue(bs.keeps_up(19800, 1e9, 20000))
        self.assertFalse(bs.keeps_up(19799, 1e9, 20000))
        self.assertFalse(bs.keeps_up(100, 0, 20000))


class BudgetTest(unittest.TestCase):
    def test_blocks_to_decide(self):
        clear = [(200, 100), (205, 100), (195, 100), (201, 100)]
        self.assertEqual(bs.blocks_to_decide(clear, True, "98.33"), 2)
        # ~12% advantage, ~3.5% pair spread: undecided at 2 blocks, decided at 4
        mid = [(115, 100), (108, 100), (117, 100), (110, 100)]
        self.assertEqual(bs.blocks_to_decide(mid, True, "98.33"), 4)
        # ~7.7% with the same spread never clears 1.05 by 8 blocks
        near = [(110, 100), (103, 100), (112, 100), (105, 100)]
        self.assertIsNone(bs.blocks_to_decide(near, True, "98.33"))

    def test_next_look(self):
        self.assertEqual(bs.next_look(2), 4)
        self.assertEqual(bs.next_look(4), 8)
        self.assertIsNone(bs.next_look(8))

    def test_pick_next_prefers_fewest_extra_blocks(self):
        cells = [{"name": "far", "blocks": 2, "need": 8}, {"name": "near", "blocks": 2, "need": 4},
                 {"name": "hopeless", "blocks": 2, "need": None}, {"name": "spent", "blocks": 8, "need": None}]
        self.assertEqual(bs.pick_next(cells), "near")
        self.assertEqual(bs.pick_next([cells[2], cells[3]]), "hopeless")
        self.assertIsNone(bs.pick_next([cells[3]]))
        self.assertEqual(bs.pick_next([cells[0], cells[2]]), "far")  # decidable before undecidable


if __name__ == "__main__":
    unittest.main()
