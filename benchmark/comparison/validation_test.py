"""Read-result mismatches must invalidate a trial even with valid final totals."""
from queue import Queue
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from run import ResultMismatch, oltp_child, trial_is_valid, validate_read_result


class ValidationTest(unittest.TestCase):
    def test_sql_conflict_can_keep_a_correct_trial_valid(self):
        self.assertTrue(trial_is_valid([{'errors': 1, 'validation_failures': 0}],
                                       1, True, None))

    def test_read_mismatch_invalidates_conserved_final_state(self):
        self.assertFalse(trial_is_valid([{'errors': 1, 'validation_failures': 1}],
                                        1, True, None))

    def test_htap_needs_success_inside_window_for_both_roles(self):
        reader = dict(role="reader", completed=1)
        writer = dict(role="transaction", completed=1, errors=2)
        stalled = dict(completed=0, all_success=4, crossing=1)
        self.assertTrue(trial_is_valid([reader], 1, True, None, "htap"))
        self.assertTrue(trial_is_valid([reader, writer], 2, True, None, "htap"))
        self.assertFalse(trial_is_valid([reader | stalled], 1, True, None, "htap"))
        self.assertFalse(trial_is_valid([reader | stalled, writer], 2, True, None, "htap"))
        self.assertFalse(trial_is_valid([reader, writer | stalled], 2, True, None, "htap"))

    def test_reader_progress_counts_only_whole_queries_and_includes_edge_gaps(self):
        # Window [12, 22]. Each request checks the loop, starts, then finishes.
        for requests, expected, crossing in [
            ([(10, 13), (13, 14), (15, 20), (21, 23)], (2, 2000, 8000, 6000), 2),
            ([(12, 13)], (1, 1000, 1000, 9000), 0),
            ([(12, 22)], (1, 10000, 10000, 10000), 0),
            ([(10, 11), (11, 23)], (0, None, None, 10000), 1),
        ]:
            with self.subTest(requests=requests):
                clock = [10] + [t for a, b in requests for t in (a, a, b)] + [23]
                results = Queue()
                with patch("run.Client") as client, patch("run.time.perf_counter", side_effect=clock):
                    client.return_value.execute.return_value = [(0, 10000000)]
                    oltp_child("tinylamb", {}, "htap", 0, 1, 100, 100, 1, 30, 2, 10,
                               SimpleNamespace(value=10), Queue(), results)
                worker = results.get_nowait()
                count, first, last, gap = expected
                self.assertEqual(worker["completed"], count)
                self.assertEqual(worker["crossing"], crossing)
                self.assertEqual(worker["reader_progress"], dict(
                    completed=count, first_ms=first, last_ms=last, max_gap_ms=gap))

    def test_ordered_nonkey_rows_are_checked_exactly(self):
        sql = ['SELECT id, balance FROM accounts WHERE bucket = 7 ORDER BY id LIMIT 10']
        rows = [(i, 100000) for i in range(7, 1000, 100)]
        validate_read_result('nonkey_read', rows, sql, 1000, 1000, 'transaction')
        with self.assertRaises(ResultMismatch):
            validate_read_result('nonkey_read', rows[::-1], sql, 1000, 1000, 'transaction')

    def test_htap_wrong_sum_and_malformed_rows_are_correctness_failures(self):
        for rows in [[(0, 1)], [(0,)]]:
            with self.subTest(rows=rows), self.assertRaises(ResultMismatch):
                validate_read_result('htap', rows, [], 100, 1000, 'reader')

    def test_noop_and_point_results_are_checked(self):
        for name in ('noop', 'point_read'):
            with self.subTest(name=name), self.assertRaises(ResultMismatch):
                validate_read_result(name, [(0,)], [], 100, 1000, 'transaction')

    def test_range_sum_checks_full_and_truncated_ranges(self):
        for low, high in ((0, 99), (9901, 9999), (9999, 9999)):
            sql = [f'SELECT SUM(balance) FROM accounts WHERE id BETWEEN {low} AND {high}']
            expected = 100000 * (high - low + 1)
            validate_read_result('range_read', [(expected,)], sql, 10000, 1000000, 'transaction')
            for result in ([(expected + 1,)], [(None,)], [], [(expected,), (expected,)]):
                with self.subTest(low=low, result=result), self.assertRaises(ResultMismatch):
                    validate_read_result('range_read', result, sql, 10000, 1000000, 'transaction')

    def test_range_malformed_bounds_invalidate_result(self):
        with self.assertRaises(ResultMismatch):
            validate_read_result('range_read', [(100000,)], ['bad SQL'], 10000, 1000000, 'transaction')


if __name__ == '__main__':
    unittest.main()
