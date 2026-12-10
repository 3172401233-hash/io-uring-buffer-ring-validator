import unittest

from io_uring_buffer_ring_validator.kernel import complete_read_sqe, drain_submission_queue
from io_uring_buffer_ring_validator.models import Completion, Limits, RequestStatus
from io_uring_buffer_ring_validator.payload import build_payload, parse_payload
from io_uring_buffer_ring_validator.runtime import SafeIoUring


def small_limits(**overrides):
    values = dict(
        sq_entries=16,
        cq_entries=32,
        buffer_ring_entries=8,
        buffer_count=8,
        buffer_size=256,
        read_size=64,
        max_active_requests=32,
        max_pending_cancellations=32,
        max_terminal_records=128,
        max_trace_events=2048,
        max_workers=4,
    )
    values.update(overrides)
    return Limits(**values)


class SafeRuntimeProtocolTests(unittest.TestCase):
    def test_normal_read_delivers_token_bound_payload_once(self):
        runtime = SafeIoUring(small_limits())
        handle = runtime.submit_read("worker-a", length=64)
        sqe = runtime.pop_sqe()
        self.assertIsNotNone(sqe)
        complete_read_sqe(runtime, sqe)

        result = handle.wait(timeout=2.0)
        self.assertTrue(result.ok)
        header = parse_payload(result.data)
        self.assertEqual(header.request_id, handle.request_id)
        self.assertEqual(header.token_tag, handle.token.encode())
        self.assertEqual(runtime.counters.completed, 1)
        self.assertEqual(runtime.counters.buffer_mismatch, 0)

        duplicate = Completion(
            cqe_id="DUPLICATE-CQE",
            kind="read",
            user_data=handle.token,
            request_token=handle.token,
            res=len(result.data),
            created_ns=runtime._now_ns(),
            bid=result.bid,
            buffer_incarnation=result.buffer_incarnation,
            payload=result.data,
        )
        runtime.publish_completion(duplicate)
        runtime.drain_cq()
        self.assertEqual(runtime.counters.duplicate_cqe, 1)

        report = runtime.close()
        self.assertEqual(report["remaining_ring_slots"], 0)

    def test_cancelled_late_cqe_is_discarded_and_buffer_waits_for_it(self):
        runtime = SafeIoUring(
            small_limits(buffer_ring_entries=1, buffer_count=1)
        )
        first = runtime.submit_read("worker-a", length=64)
        sqe_first = runtime.pop_sqe()
        first_incarnation = first._record.buffer_incarnation

        cancel = first.cancel("unit-cancel")
        self.assertTrue(cancel.changed)
        cancelled_result = first.wait(timeout=1.0)
        self.assertEqual(cancelled_result.status, RequestStatus.CANCELLED)
        self.assertIsNone(cancelled_result.data)

        record = runtime.active_requests.get(first.token)
        self.assertEqual(runtime.buffers.buffers[record.bid].state, "draining")
        self.assertEqual(drain_submission_queue(runtime), 1)

        complete_read_sqe(runtime, sqe_first)
        runtime.drain_cq()
        reconciled = runtime.terminal_requests.get(first.token)
        self.assertEqual(reconciled.late_payload_discarded, 1)
        self.assertEqual(runtime.buffers.buffers[0].state, "free")

        second = runtime.submit_read("worker-a", length=64)
        second_record = runtime.active_requests.get(second.token)
        self.assertEqual(second_record.bid, 0)
        self.assertEqual(
            second_record.buffer_incarnation, first_incarnation + 1
        )
        sqe_second = runtime.pop_sqe()
        complete_read_sqe(runtime, sqe_second)
        second_result = second.wait(timeout=2.0)
        self.assertTrue(second_result.ok)
        self.assertEqual(
            parse_payload(second_result.data).request_id, second.request_id
        )

        stale_old_cqe = Completion(
            cqe_id="STALE-OLD-GENERATION",
            kind="read",
            user_data=first.token,
            request_token=first.token,
            res=64,
            created_ns=runtime._now_ns(),
            bid=0,
            buffer_incarnation=first_incarnation,
            payload=build_payload(first.request_id, first.token, 64),
        )
        runtime.publish_completion(stale_old_cqe)
        runtime.drain_cq()
        self.assertGreaterEqual(runtime.counters.duplicate_cqe, 1)
        self.assertEqual(
            parse_payload(second.result.data).request_id, second.request_id
        )
        self.assertEqual(len(runtime.protocol_violations), 0)

        report = runtime.close()
        self.assertEqual(report["remaining_ring_slots"], 0)

    def test_worker_exit_fences_active_request_and_reconciles_late_cqe(self):
        runtime = SafeIoUring(small_limits())
        handle = runtime.submit_read("exiting-worker", length=64)
        self.assertTrue(runtime.deregister_worker("exiting-worker"))
        self.assertIsNone(runtime.workers.get("exiting-worker"))

        result = handle.wait(timeout=1.0)
        self.assertEqual(result.status, RequestStatus.EXIT_CANCELLED)
        self.assertIsNone(result.data)

        drain_submission_queue(runtime)
        runtime.drain_cq()
        self.assertTrue(runtime.wait_idle(timeout=2.0))
        self.assertEqual(runtime.counters.exit_cancelled, 1)
        self.assertEqual(runtime.counters.late_after_cancel, 1)
        self.assertEqual(len(runtime.protocol_violations), 0)
        report = runtime.close()
        self.assertEqual(report["remaining_ring_slots"], 0)

    def test_submission_after_close_is_rejected(self):
        runtime = SafeIoUring(small_limits())
        runtime.close()
        with self.assertRaises(Exception):
            runtime.submit_read("worker-a", length=64)


if __name__ == "__main__":
    unittest.main()
