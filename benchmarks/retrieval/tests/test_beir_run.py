"""python3 -m unittest test_beir_run (from this folder)"""
import math
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from beir_run import bootstrap_interval, randomization_p, score  # noqa: E402


class Significance(unittest.TestCase):
    def test_no_difference_gives_one_and_a_consistent_one_gives_a_small_p(self):
        self.assertEqual(randomization_p([0.5] * 20, [0.5] * 20, rounds=200), 1.0)
        self.assertLess(randomization_p([1.0] * 20, [0.0] * 20, rounds=2000), 0.01)
        self.assertEqual(bootstrap_interval([1.0] * 5, [0.0] * 5, rounds=200), [1.0, 1.0])


class Score(unittest.TestCase):
    def test_ndcg_and_recall_over_every_judged_query(self):
        qrels = {"a": {"x": 1, "y": 1}, "b": {"z": 1}}
        got = score({"a": ["n", "x"]}, qrels)  # b has no results and counts as zero
        ideal = 1 + 1 / math.log2(3)
        self.assertEqual(got, {"ndcg_cut_10": round((1 / math.log2(3)) / ideal / 2, 4), "recall_100": 0.25})


if __name__ == "__main__":
    unittest.main()
