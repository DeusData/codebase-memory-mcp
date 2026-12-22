"""Contract tests with synthetic trials only. These rows are never benchmark results."""
import copy
import importlib.util
from pathlib import Path
import unittest


script = Path(__file__).resolve().parents[1] / "scripts" / "score-verification-sessions.py"
spec = importlib.util.spec_from_file_location("score", script)
score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score)


def trials():
    for task, expected in (("contract", True), ("ordinary", False)):
        for arm in "ABCD":
            used = expected and arm != "A"
            yield dict(task=task, seed=7, arm=arm, model="fixed", settings="fixed", dataset="test",
                       prompt="fixture", machine="host", temperature="warm", should_verify=expected,
                       verify_calls=int(used), first_valid=True if used else None, calls=2, retries=0,
                       tokens=100, correct=arm != "D" or expected, elapsed_ms=11, cpu_ms=6, peak_rss=20,
                       explanation_score=None, incorrect_decision=False)


class PairedScore(unittest.TestCase):
    def test_denominators(self):
        report = score.summarize(list(trials()))
        self.assertEqual(report["A"]["first_valid"]["n"], 0)
        self.assertIsNone(report["A"]["first_valid"]["fraction"])
        self.assertEqual(report["B"]["first_valid"]["fraction"], 1)
        self.assertEqual(report["B"]["unnecessary"]["n"], 1)
        self.assertEqual(report["D"]["tokens_per_correct"], 200)
        self.assertEqual(report["D"]["ordinary_regressions"], ["ordinary/7/warm"])
        self.assertEqual(report["C"]["latency_ms"]["warm"]["p99"], 11)
        self.assertIsNone(report["C"]["latency_ms"]["cold"])
        self.assertIsNone(report["C"]["blind_mean"])

    def test_unpaired_or_inconsistent(self):
        rows = list(trials())
        for bad in (rows[:-1], rows + rows[:1], []):
            with self.assertRaises(ValueError):
                score.summarize(bad)
        for key, value in (("model", "different"), ("prompt", "different"), ("calls", -1),
                           ("tokens", True), ("explanation_score", float("nan")),
                           ("first_valid", True), ("should_verify", False), ("verify_calls", 1)):
            bad = copy.deepcopy(rows)
            bad[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                score.summarize(bad)

    def test_pair_cold_and_warm_separately_and_report_selection_recall(self):
        warm = list(trials())
        cold = [dict(t, temperature="cold", elapsed_ms=25) for t in warm]
        cold[1].update(verify_calls=0, first_valid=None)
        report = score.summarize(warm + cold)
        self.assertEqual(report["B"]["selected_when_needed"]["fraction"], 0.5)
        self.assertEqual(report["B"]["appropriate"]["fraction"], 0.75)
        self.assertEqual(report["B"]["latency_ms"]["cold"]["p50"], 25)
        self.assertEqual(report["D"]["ordinary_regressions"], ["ordinary/7/cold", "ordinary/7/warm"])
        with self.assertRaises(ValueError):
            score.summarize(warm[:2] + cold[2:])

    def test_blind_scores_and_wrong_decisions(self):
        rows = list(trials())
        rows[1].update(explanation_score=0.25, incorrect_decision=True, correct=False)
        report = score.summarize(rows)
        self.assertEqual(report["B"]["incorrect_decisions"], ["contract/7/warm"])
        self.assertEqual(report["B"]["blind_mean"], 0.25)
        self.assertEqual(report["B"]["blind_graded"], 1)


if __name__ == "__main__":
    unittest.main()
