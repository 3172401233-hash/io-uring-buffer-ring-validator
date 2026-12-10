import json
import tempfile
import unittest
from pathlib import Path

from io_uring_buffer_ring_validator.benchmark import evaluate_slo, quick_slo
from io_uring_buffer_ring_validator.cli import main
from io_uring_buffer_ring_validator.acceptance import run_acceptance


class SloTests(unittest.TestCase):
    def test_standard_slo_meets_exact_task_budgets(self):
        result = evaluate_slo()
        ratios = result["ratios"]
        self.assertGreaterEqual(
            ratios["throughput_safe_over_baseline"], 0.75, ratios
        )
        self.assertLessEqual(
            ratios["p99_safe_over_baseline"], 1.15, ratios
        )
        self.assertTrue(result["passed"])

    def test_quick_slo_also_passes(self):
        result = quick_slo()
        self.assertTrue(result["passed"])


class AcceptanceCliTests(unittest.TestCase):
    def test_quick_acceptance_writes_report_and_passes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report_path = root / "report.json"
            summary_path = root / "summary.json"
            trace_path = root / "trace.jsonl"
            report = run_acceptance(
                output_path=report_path,
                summary_path=summary_path,
                trace_path=trace_path,
                quick=True,
            )
            self.assertTrue(report["ok"], report["gates"])
            self.assertTrue(report_path.exists())
            self.assertTrue(summary_path.exists())
            self.assertTrue(trace_path.exists())
            payload = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(payload["ok"])
            self.assertEqual(
                payload["gates"]["throughput_at_least_75_percent"], True
            )
            self.assertEqual(
                payload["gates"]["p99_increase_at_most_15_percent"], True
            )

    def test_cli_acceptance_returns_zero(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            code = main(
                [
                    "acceptance",
                    "--quick",
                    "--output",
                    str(root / "cli-report.json"),
                    "--summary",
                    str(root / "cli-summary.json"),
                    "--trace",
                    str(root / "cli-trace.jsonl"),
                ]
            )
            self.assertEqual(code, 0)


if __name__ == "__main__":
    unittest.main()
