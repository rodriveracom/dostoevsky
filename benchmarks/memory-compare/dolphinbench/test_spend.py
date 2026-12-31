"""python3 test_spend.py"""

import json
import tempfile
import unittest
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from driver import check_settings_bound
from spend import Ledger, SpendRefused

PRICES = {"input": 1.0, "output": 2.0}
USAGE = {"input_tokens": 1_000_000, "output_tokens": 500_000}  # $2


def reserve(path):
    try:
        Ledger(path, PRICES, cap_usd=10, max_call_usd=3).open_call(phase="tests")
        return True
    except SpendRefused:
        return False


class Spend(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = Ledger(Path(self.tmp.name) / "usage.jsonl", PRICES, cap_usd=10, max_call_usd=3)

    def call(self, usage=USAGE):
        self.ledger.close_call(self.ledger.open_call(phase="tests"), usage)

    def test_a_call_with_no_usage_blocks_the_total_until_reconciled(self):
        self.call()
        ident = self.ledger.open_call(phase="tests")
        with self.assertRaisesRegex(SpendRefused, "reconcile"):
            self.ledger.total("tests")
        self.ledger.close_call(ident, USAGE)
        self.assertEqual(self.ledger.total("tests"), 4.0)

    def test_the_cap_counts_unresolved_calls_at_their_worst_case(self):
        for _ in range(3):
            self.ledger.open_call(phase="tests")
        with self.assertRaisesRegex(SpendRefused, "spend cap"):
            self.ledger.open_call(phase="tests")

    def test_concurrent_processes_cannot_reserve_past_the_cap(self):
        with ProcessPoolExecutor(8) as pool:
            granted = sum(pool.map(reserve, [str(self.ledger.path)] * 40))
        self.assertEqual(granted, 3)

    def test_a_resume_with_another_configuration_is_refused(self):
        ident = self.ledger.open_call(phase="tests")
        for prices, cap, bound in ((PRICES, 10, 1), (PRICES, 100, 3), ({"input": 0.5, "output": 2.0}, 10, 3)):
            other = Ledger(self.ledger.path, prices, cap, bound)
            for attempt in (lambda: other.open_call(phase="tests"), lambda: other.close_call(ident, USAGE),
                            lambda: other.total("tests")):
                with self.assertRaisesRegex(SpendRefused, "was started with"):
                    attempt()
        Ledger(self.ledger.path, PRICES, 10, 3).close_call(ident, USAGE)  # the same configuration resumes
        self.assertEqual(self.ledger.total("tests"), 2.0)

    def test_a_call_is_closed_once(self):
        ident = self.ledger.open_call(phase="tests")
        self.ledger.close_call(ident, USAGE)
        zero = {"input_tokens": 0, "output_tokens": 0}
        with self.assertRaisesRegex(SpendRefused, "no open call"):
            self.ledger.close_call(ident, zero)
        self.assertEqual(self.ledger.total("tests"), 2.0)
        with open(self.ledger.path, "a") as fh:  # a second reconciliation line written by hand
            fh.write(json.dumps({"id": ident, **zero}) + "\n")
        with self.assertRaisesRegex(SpendRefused, "not an open call"):
            self.ledger.total("tests")

    def test_the_per_call_bound_covers_a_full_window_and_output(self):
        good = {"context_length": 1_000_000, "max_output_tokens": 500_000}
        check_settings_bound(good, PRICES, 2.0)
        for settings, bound in ((good, 1.99), ({"context_length": 10}, 9), ({**good, "max_tokens": 1}, 9),
                                ({**good, "max_output_tokens": 0}, 9), ({**good, "context_length": "1"}, 9),
                                ({**good, "model": "x"}, 9)):
            with self.assertRaises(ValueError):
                check_settings_bound(settings, PRICES, bound)

    def test_bad_usage_prices_and_an_oversized_call_are_refused(self):
        for usage in (None, {"input_tokens": 1}, {"input_tokens": -1, "output_tokens": 0},
                      {"input_tokens": 1.5, "output_tokens": 0}, {**USAGE, "cache_read_input_tokens": 1}):
            with self.assertRaises(SpendRefused):
                self.ledger.cost(usage)
        for price in (None, 0, float("nan")):
            with self.assertRaises(SpendRefused):
                Ledger("x", {"input": price, "output": 1}, 1, 1)
        with self.assertRaisesRegex(SpendRefused, "above max_call_usd"):
            self.call({"input_tokens": 4_000_000, "output_tokens": 0})
        self.assertEqual(self.ledger.total("tests"), 4.0)  # still charged


if __name__ == "__main__":
    unittest.main()
