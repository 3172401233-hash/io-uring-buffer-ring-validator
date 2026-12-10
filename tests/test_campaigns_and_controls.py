import tempfile
import unittest
from pathlib import Path

from io_uring_buffer_ring_validator.naive import run_naive_control
from io_uring_buffer_ring_validator.scenario import (
    run_canonical_campaign,
    run_memory_pressure,
    run_ring_wrap_campaign,
    run_thread_stress,
)


class CampaignTests(unittest.TestCase):
    def test_canonical_chaos_campaign_passes_all_checks(self):
        with tempfile.TemporaryDirectory() as directory:
            trace = Path(directory) / "trace.jsonl"
            result = run_canonical_campaign(trace_path=trace)
            self.assertTrue(result["ok"], [c for c in result["checks"] if not c["ok"]])
            self.assertTrue(trace.exists())
            trace_lines = trace.read_text(encoding="utf-8").splitlines()
            self.assertGreater(len(trace_lines), 100)
            self.assertEqual(result["trace_events"], len(trace_lines) + 1)
            self.assertEqual(result["shutdown"]["remaining_ring_slots"], 0)
            evidence = result["evidence"]
            self.assertEqual(evidence["r1_late_payloads_discarded"], 1)
            self.assertEqual(evidence["r3_late_payloads_discarded"], 1)
            self.assertGreaterEqual(evidence["counters"]["duplicate_cqe"], 1)

    def test_ring_wrap_matrix_passes(self):
        result = run_ring_wrap_campaign()
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(result["profiles"]), 3)
        for profile in result["profiles"]:
            self.assertTrue(profile["ok"], profile["name"])
            self.assertEqual(profile["shutdown_remaining_slots"], 0)

    def test_memory_pressure_enforces_caps(self):
        result = run_memory_pressure()
        self.assertTrue(result["ok"], [c for c in result["checks"] if not c["ok"]])
        names = {check["name"] for check in result["checks"] if check["ok"]}
        self.assertIn("memory:active_request_hard_cap", names)
        self.assertIn("memory:sq_ring_hard_cap", names)
        self.assertIn("memory:cancellation_record_cap_rejects_overflow", names)
        self.assertIn("memory:registered_buffer_cap_rejects_overflow", names)

    def test_quick_real_thread_stress_passes(self):
        result = run_thread_stress(quick=True, workers=4, operations_per_worker=48)
        self.assertTrue(result["ok"], [c for c in result["checks"] if not c["ok"]])
        self.assertEqual(result["total_operations"], 192)
        self.assertEqual(result["shutdown_remaining_slots"], 0)

    def test_naive_control_reproduces_all_target_pathologies(self):
        result = run_naive_control()
        self.assertTrue(result["control_reproduction_ok"], result["pathology_counts"])
        counts = result["pathology_counts"]
        for code in (
            "BUFFER_REUSED_BEFORE_LATE_COMPLETION",
            "CANCELLED_LATE_RESULT_DELIVERED",
            "CROSS_REQUEST_PAYLOAD_MISMATCH",
            "CQE_MISMATCH_BY_REUSED_BID",
            "RING_INDEX_ADVANCED_WITHOUT_CQE",
            "STALE_WRAPPED_CQE_DUPLICATE",
        ):
            self.assertIn(code, counts)
        key = result["key_evidence"]
        self.assertEqual(key["r1_caller_actual_payload_request_id"], 2)
        self.assertEqual(key["r3_terminal_count"], 0)


if __name__ == "__main__":
    unittest.main()
