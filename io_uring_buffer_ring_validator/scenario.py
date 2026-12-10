"""Deterministic chaos campaigns, real-thread stress and resource pressure."""

from __future__ import annotations

import json
import random
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional

from .benchmark import evaluate_slo
from .bounded import TraceLog
from .errors import CapacityExceeded, RingFullError
from .kernel import (
    ThreadedKernelDriver,
    complete_read_sqe,
    drain_submission_queue,
    process_one_sqe,
)
from .models import Completion, Limits, RequestStatus, Submission
from .naive import run_naive_control
from .payload import parse_payload
from .runtime import SafeIoUring
from .verifier import all_passed, checks_to_dicts, check, verify_runtime, verify_shutdown


@dataclass
class CampaignResult:
    name: str
    ok: bool
    checks: list[dict[str, Any]]
    evidence: dict[str, Any]


def _payload_request_id(data: Optional[bytes]) -> Optional[int]:
    if not data:
        return None
    try:
        return parse_payload(data).request_id
    except ValueError:
        return None


def _write_trace_jsonl(trace: TraceLog, path: str | Path) -> str:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as handle:
        for event in trace.values():
            handle.write(json.dumps(asdict(event), ensure_ascii=False, sort_keys=True) + "\n")
    return str(output)


def run_canonical_campaign(
    trace_path: Optional[str | Path] = "artifacts/trace.jsonl",
) -> dict[str, Any]:
    """The exact dangerous interleaving from the task statement."""
    limits = Limits(
        sq_entries=8,
        cq_entries=16,
        buffer_ring_entries=8,
        buffer_count=8,
        buffer_size=256,
        read_size=64,
        max_active_requests=32,
        max_pending_cancellations=32,
        max_terminal_records=256,
        max_trace_events=8192,
        max_workers=8,
        max_orphan_completions=32,
        max_total_bytes=4 * 1024 * 1024,
    )
    trace = TraceLog(limits.max_trace_events)
    runtime = SafeIoUring(limits, trace=trace)
    checks: list[Any] = []
    evidence: dict[str, Any] = {}
    trace_file: Optional[str] = None

    try:
        for worker_id in ("worker-a", "worker-b", "worker-c", "worker-d"):
            runtime.register_worker(worker_id)

        # Warm up and force SQ/CQ/buffer-ring wraps with balanced traffic.
        for index in range(24):
            worker_id = f"worker-{chr(ord('a') + index % 4)}"
            handle = runtime.submit_read(worker_id, length=64)
            sqe = runtime.pop_sqe()
            assert sqe is not None
            complete_read_sqe(runtime, sqe)
            result = handle.wait(timeout=2.0)
            assert result.ok, result.reason

        evidence["warmup_operations"] = 24
        evidence["warmup_sq_wrap_count"] = runtime.sq.wrap_count
        evidence["warmup_cq_wrap_count"] = runtime.cq.wrap_count
        evidence["warmup_buffer_ring_wrap_count"] = (
            runtime.buffers.descriptor_ring.wrap_count
        )

        # Critical request R1 owns numeric bid 0 after the balanced cycle.
        r1 = runtime.submit_read("worker-a", length=64)
        sqe_r1 = runtime.pop_sqe()
        assert sqe_r1 is not None
        r1_token = r1.token
        r1_record = runtime.active_requests.get(r1_token)
        assert r1_record is not None
        r1_request_id = r1_record.request_id
        r1_bid = r1_record.bid
        r1_incarnation = r1_record.buffer_incarnation
        evidence["r1"] = {
            "token": r1_token,
            "request_id": r1_request_id,
            "bid": r1_bid,
            "buffer_incarnation": r1_incarnation,
        }

        r2 = runtime.submit_read("worker-b", length=64)
        sqe_r2 = runtime.pop_sqe()
        assert sqe_r2 is not None
        r3 = runtime.submit_read("worker-c", length=64)
        sqe_r3 = runtime.pop_sqe()
        assert sqe_r3 is not None
        r3_token = r3.token

        # Cancellation is installed before R1's kernel completion is drained.
        cancel_result = r1.cancel("canonical:cancel-before-late-cqe")
        r1_terminal = r1.wait(timeout=1.0)
        buffer0_state_after_cancel = runtime.buffers.buffers[r1_bid].state

        # Worker-c exits while R3 is still associated with the shared runtime.
        worker_exit_ok = runtime.deregister_worker(
            "worker-c", "canonical:thread-exit"
        )
        r3_record_before_late = runtime.active_requests.get(r3_token)
        assert r3_record_before_late is not None

        # R2 completes normally through its own token-bound lease.
        complete_read_sqe(runtime, sqe_r2)
        r2_result = r2.wait(timeout=2.0)
        assert r2_result.ok

        # The two cancellation SQEs share the same SQ and get ACK CQEs.
        cancel_sqe_count = drain_submission_queue(runtime)
        runtime.drain_cq()
        evidence["cancel_sqes_processed"] = cancel_sqe_count

        # Other workers keep traffic flowing while R1/R3 buffers are pinned.
        churn_successes = 0
        for index in range(16):
            worker_id = ("worker-a", "worker-b", "worker-d")[index % 3]
            handle = runtime.submit_read(worker_id, length=64)
            sqe = runtime.pop_sqe()
            assert sqe is not None
            complete_read_sqe(runtime, sqe)
            result = handle.wait(timeout=2.0)
            if result.ok:
                churn_successes += 1
        evidence["wrap_churn_successes"] = churn_successes

        # Late R1 success arrives after cancellation and after ring wraps.
        complete_read_sqe(
            runtime,
            sqe_r1,
            cqe_id="CQE-CANONICAL-LATE-R1-AFTER-CANCEL",
        )
        runtime.drain_cq()
        r1_after_late = runtime.terminal_requests.get(r1_token) or r1_record

        # Late R3 completion arrives after its worker thread exited.
        complete_read_sqe(
            runtime,
            sqe_r3,
            cqe_id="CQE-CANONICAL-LATE-R3-AFTER-WORKER-EXIT",
        )
        runtime.drain_cq()
        r3_after_late = runtime.terminal_requests.get(r3_token) or r3_record_before_late

        evidence["buffer0_state_after_r1_late_cqe"] = runtime.buffers.buffers[
            r1_bid
        ].state
        evidence["r1_late_payloads_discarded"] = r1_after_late.late_payload_discarded
        evidence["r3_late_payloads_discarded"] = r3_after_late.late_payload_discarded

        # Only after the old late CQE is reconciled can numeric bid 0 be reused.
        reuse_handle: Optional[Any] = None
        reuse_sqe: Optional[Any] = None
        throwaway_reuses = 0
        for _attempt in range(16):
            handle = runtime.submit_read("worker-a", length=64)
            record = runtime.active_requests.get(handle.token)
            sqe = runtime.pop_sqe()
            assert sqe is not None
            if record is not None and record.bid == r1_bid:
                reuse_handle = handle
                reuse_sqe = sqe
                break
            complete_read_sqe(runtime, sqe)
            handle.wait(timeout=2.0)
            throwaway_reuses += 1

        assert reuse_handle is not None and reuse_sqe is not None
        reuse_record = runtime.active_requests.get(reuse_handle.token)
        assert reuse_record is not None
        reuse_incarnation = reuse_record.buffer_incarnation
        complete_read_sqe(runtime, reuse_sqe)
        reuse_result = reuse_handle.wait(timeout=2.0)

        # Inject a stale old-generation R1 CQE after bid 0 has a new lease.
        stale_payload = build_campaign_payload(
            r1_request_id, r1_token, length=64, seed=r1_request_id
        )
        stale_cqe = Completion(
            cqe_id="CQE-CANONICAL-STALE-R1-AFTER-BID-REUSE",
            kind="read",
            user_data=r1_token,
            request_token=r1_token,
            res=64,
            created_ns=runtime._now_ns(),
            bid=r1_bid,
            buffer_incarnation=r1_incarnation,
            payload=stale_payload,
        )
        runtime.publish_completion(stale_cqe)
        runtime.drain_cq()
        runtime.wait_idle(timeout=5.0)

        checks.extend(verify_runtime(runtime, expected_cancellations=2))

        published_seqs = [
            event.details.get("event_seq")
            for event in runtime.trace.values()
            if event.category == "cqe_published"
        ]
        checks.append(
            check(
                "canonical:cqe_event_sequence_contiguous",
                published_seqs == list(range(1, len(published_seqs) + 1)),
                "published CQE event sequence has no index-only gap",
                observed={"first": published_seqs[:3], "last": published_seqs[-3:], "count": len(published_seqs)},
                expected=f"1..{len(published_seqs)}",
            )
        )
        checks.append(
            check(
                "canonical:all_three_rings_wrapped",
                runtime.sq.wrap_count >= 1
                and runtime.cq.wrap_count >= 1
                and runtime.buffers.descriptor_ring.wrap_count >= 1,
                "SQ, CQ and registered-buffer ring all crossed at least one wrap",
                observed={
                    "sq_wrap": runtime.sq.wrap_count,
                    "cq_wrap": runtime.cq.wrap_count,
                    "buffer_ring_wrap": runtime.buffers.descriptor_ring.wrap_count,
                },
                expected="all >= 1",
            )
        )
        checks.append(
            check(
                "canonical:r1_cancellation_is_unique_terminal_without_data",
                cancel_result.changed
                and r1_terminal.status == RequestStatus.CANCELLED
                and r1_terminal.data is None
                and not r1_record.data_delivered,
                "R1 receives one cancellation terminal and no business bytes",
                observed={
                    "cancel_changed": cancel_result.changed,
                    "terminal": r1_terminal.status,
                    "data": r1_terminal.data,
                },
                expected={"status": "cancelled", "data": None},
            )
        )
        checks.append(
            check(
                "canonical:buffer_pinned_during_cancellation_drain",
                buffer0_state_after_cancel == "draining"
                and evidence["buffer0_state_after_r1_late_cqe"] == "free",
                "bid 0 stays draining until R1 late CQE is consumed, then becomes free",
                observed={
                    "after_cancel": buffer0_state_after_cancel,
                    "after_late_cqe": evidence["buffer0_state_after_r1_late_cqe"],
                },
                expected={"after_cancel": "draining", "after_late_cqe": "free"},
            )
        )
        checks.append(
            check(
                "canonical:r1_late_result_discarded_once",
                r1_after_late.terminal_state == RequestStatus.CANCELLED
                and r1_after_late.late_payload_discarded == 1
                and r1_after_late.data_delivered is False,
                "late R1 success is consumed and discarded without business delivery",
                observed={
                    "terminal": r1_after_late.terminal_state,
                    "discarded": r1_after_late.late_payload_discarded,
                    "data_delivered": r1_after_late.data_delivered,
                },
                expected={"discarded": 1, "data_delivered": False},
            )
        )
        checks.append(
            check(
                "canonical:worker_exit_fences_r3_and_reconciles_late",
                worker_exit_ok
                and runtime.workers.get("worker-c") is None
                and r3_after_late.terminal_state == RequestStatus.EXIT_CANCELLED
                and r3_after_late.late_payload_discarded == 1,
                "exiting worker's request is fenced and its late CQE is reconciled",
                observed={
                    "worker_removed": runtime.workers.get("worker-c") is None,
                    "terminal": r3_after_late.terminal_state,
                    "late_discarded": r3_after_late.late_payload_discarded,
                    "worker_exit_count": runtime.counters.worker_exits,
                },
                expected={"terminal": "exit_cancelled", "late_discarded": 1},
            )
        )
        checks.append(
            check(
                "canonical:reused_bid_has_new_incarnation_and_correct_data",
                reuse_result.ok
                and reuse_result.bid == r1_bid
                and reuse_result.buffer_incarnation == r1_incarnation + 1
                and _payload_request_id(reuse_result.data) == reuse_handle.request_id,
                "numeric bid reuse is safe because incarnation and token bind the new lease",
                observed={
                    "reuse_request_id": reuse_handle.request_id,
                    "bid": reuse_result.bid,
                    "old_incarnation": r1_incarnation,
                    "new_incarnation": reuse_result.buffer_incarnation,
                    "payload_request_id": _payload_request_id(reuse_result.data),
                    "throwaway_cycles": throwaway_reuses,
                },
                expected={"payload_request_id": reuse_handle.request_id},
            )
        )
        checks.append(
            check(
                "canonical:stale_old_cqe_does_not_misroute_to_reuse",
                runtime.counters.duplicate_cqe >= 1
                and _payload_request_id(reuse_result.data) == reuse_handle.request_id,
                "old-generation duplicate CQE is deduplicated and cannot overwrite R4 result",
                observed={
                    "duplicate_cqes": runtime.counters.duplicate_cqe,
                    "r4_payload_request_id": _payload_request_id(reuse_result.data),
                },
                expected={"duplicate_cqes >=": 1, "r4_payload": reuse_handle.request_id},
            )
        )
        checks.append(
            check(
                "canonical:zero_protocol_violations",
                len(runtime.protocol_violations) == 0
                and runtime.counters.buffer_mismatch == 0
                and runtime.counters.payload_mismatch == 0
                and runtime.counters.orphan_cqe == 0,
                "safe interleaving produces no identity or ring protocol violation",
                observed=runtime.counters.to_dict(),
                expected="all mismatch/orphan counters zero",
            )
        )

        resource_before_close = runtime.resource_snapshot()
        if trace_path is not None:
            trace_file = _write_trace_jsonl(trace, trace_path)
        shutdown = runtime.close("canonical_campaign_process_exit")
        checks.extend(verify_shutdown(shutdown))

        ok = all_passed(checks)
        evidence["counters"] = runtime.counters.to_dict()
        evidence["resource_high_water"] = {
            "sq": resource_before_close["submission_ring"]["high_water_mark"],
            "cq": resource_before_close["completion_ring"]["high_water_mark"],
            "buffer_ring": resource_before_close["buffer_ring"]["high_water_mark"],
            "active_requests": resource_before_close["active_requests"]["high_water_mark"],
            "pending_cancellations": resource_before_close[
                "pending_cancellations"
            ]["high_water_mark"],
            "terminal_requests": resource_before_close["terminal_requests"]["high_water_mark"],
            "trace": resource_before_close["trace"]["high_water_mark"],
            "estimated_total_bytes": resource_before_close["estimated_total_bytes"],
        }
        return {
            "name": "canonical_buffer_ring_chaos",
            "ok": ok,
            "checks": checks_to_dicts(checks),
            "evidence": evidence,
            "resource_before_close": resource_before_close,
            "shutdown": shutdown,
            "trace_path": trace_file,
            "trace_events": len(trace),
        }
    finally:
        if not runtime.closed:
            runtime.close("canonical_campaign_cleanup")
            if trace_path is not None and trace_file is None:
                _write_trace_jsonl(trace, trace_path)


def build_campaign_payload(request_id: int, token: str, length: int, seed: int) -> bytes:
    from .payload import build_payload

    return build_payload(request_id, token, length, seed=seed)


def _run_wrap_profile(
    name: str,
    operations: int,
    *,
    cancel_every: Optional[int],
    seed: int,
) -> dict[str, Any]:
    limits = Limits(
        sq_entries=8,
        cq_entries=8,
        buffer_ring_entries=8,
        buffer_count=8,
        buffer_size=128,
        read_size=64,
        max_active_requests=64,
        max_pending_cancellations=64,
        max_terminal_records=512,
        max_trace_events=20000,
        max_workers=8,
        max_orphan_completions=64,
        max_total_bytes=2 * 1024 * 1024,
    )
    runtime = SafeIoUring(limits, TraceLog(limits.max_trace_events))
    rng = random.Random(seed)
    checks: list[Any] = []
    cancel_count = 0
    success_count = 0

    def process_handle_read(token: str) -> None:
        for _attempt in range(32):
            sqe = runtime.pop_sqe()
            if sqe is None:
                raise RuntimeError(f"missing SQE for {token}")
            if sqe.opcode == "READ" and sqe.request_token == token:
                complete_read_sqe(runtime, sqe)
                return
            # Older cancellation control SQEs can be ahead of this read.
            process_one_sqe(runtime, sqe)
        raise RuntimeError(f"did not find READ SQE for {token}")

    try:
        for index in range(operations):
            worker_id = f"wrap-worker-{index % 4}"
            handle = runtime.submit_read(worker_id, length=64)
            forced_cancel = cancel_every is not None and index % cancel_every == 0
            random_cancel = rng.random() < 0.08
            if forced_cancel or random_cancel:
                handle.cancel(f"{name}:cancel-{index}")
                cancel_count += 1
            process_handle_read(handle.token)
            result = handle.wait(timeout=3.0)
            if result.ok:
                success_count += 1

        drain_submission_queue(runtime)
        runtime.drain_cq()
        idle = runtime.wait_idle(timeout=5.0)
        checks.extend(verify_runtime(runtime, expected_cancellations=cancel_count))
        checks.append(
            check(
                f"{name}:idle",
                idle,
                "all wrap profile associations settled",
                observed=idle,
                expected=True,
            )
        )
        checks.append(
            check(
                f"{name}:wraps",
                runtime.sq.wrap_count >= 1
                and runtime.cq.wrap_count >= 1
                and runtime.buffers.descriptor_ring.wrap_count >= 1,
                "small rings wrapped during the profile",
                observed={
                    "sq": runtime.sq.wrap_count,
                    "cq": runtime.cq.wrap_count,
                    "buffer": runtime.buffers.descriptor_ring.wrap_count,
                },
                expected="all >= 1",
            )
        )
        shutdown = runtime.close(f"{name}:exit")
        checks.extend(verify_shutdown(shutdown))
        return {
            "name": name,
            "ok": all_passed(checks),
            "operations": operations,
            "cancel_count": cancel_count,
            "success_count": success_count,
            "checks": checks_to_dicts(checks),
            "shutdown_remaining_slots": shutdown["remaining_ring_slots"],
        }
    finally:
        if not runtime.closed:
            runtime.close(f"{name}:cleanup")


def run_ring_wrap_campaign() -> dict[str, Any]:
    profiles = [
        _run_wrap_profile("wrap-fixed-cancel", 128, cancel_every=17, seed=101),
        _run_wrap_profile("wrap-random-cancel", 256, cancel_every=None, seed=202),
        _run_wrap_profile("wrap-high-cancel", 96, cancel_every=3, seed=303),
    ]
    return {
        "name": "ring_wrap_matrix",
        "ok": all(profile["ok"] for profile in profiles),
        "profiles": profiles,
        "check_count": sum(len(profile["checks"]) for profile in profiles),
    }


def run_memory_pressure() -> dict[str, Any]:
    checks: list[Any] = []
    evidence: dict[str, Any] = {}

    limits = Limits(
        sq_entries=4,
        cq_entries=4,
        buffer_ring_entries=4,
        buffer_count=4,
        buffer_size=64,
        read_size=32,
        max_active_requests=4,
        max_pending_cancellations=4,
        max_terminal_records=8,
        max_trace_events=64,
        max_workers=2,
        max_orphan_completions=4,
        max_total_bytes=512 * 1024,
    )
    runtime = SafeIoUring(limits, TraceLog(limits.max_trace_events))
    try:
        handles = [runtime.submit_read("pressure", length=32) for _ in range(4)]
        active_rejected = False
        try:
            runtime.submit_read("pressure", length=32)
        except CapacityExceeded:
            active_rejected = True
        checks.append(
            check(
                "memory:active_request_hard_cap",
                active_rejected and len(runtime.active_requests) == 4,
                "fifth unresolved request is rejected at the active-request cap",
                observed={"active": len(runtime.active_requests), "cap": 4},
                expected="CapacityExceeded at 4",
            )
        )
        ring_rejected = False
        try:
            runtime.sq.push(
                Submission(
                    sqe_id="SQE-OVERFLOW",
                    opcode="READ",
                    user_data="OVERFLOW",
                    created_ns=0,
                )
            )
        except RingFullError:
            ring_rejected = True
        checks.append(
            check(
                "memory:sq_ring_hard_cap",
                ring_rejected and runtime.sq.used == 4,
                "fifth SQE cannot overwrite a full ring slot",
                observed={"used": runtime.sq.used, "capacity": 4},
                expected="RingFullError at 4",
            )
        )
        for handle in handles:
            handle.cancel("memory-pressure")
        checks.append(
            check(
                "memory:pending_cancellation_hard_cap",
                len(runtime.cancellations) == 4
                and runtime.cancellations.high_water == 4,
                "cancellation registry reaches its exact count cap",
                observed=runtime.cancellations.snapshot(),
                expected={"items": 4, "max_items": 4},
            )
        )
        snapshot = runtime.resource_snapshot()
        checks.append(
            check(
                "memory:tiny_profile_byte_limit",
                snapshot["estimated_total_bytes"] <= limits.max_total_bytes,
                "all fixed payloads and bounded structures fit the byte budget",
                observed=snapshot["estimated_total_bytes"],
                expected=f"<= {limits.max_total_bytes}",
            )
        )
        shutdown = runtime.close("memory_pressure_exit")
        checks.extend(verify_shutdown(shutdown))
        evidence["first_profile_snapshot"] = snapshot
    finally:
        if not runtime.closed:
            runtime.close("memory_pressure_cleanup")

    cancellation_limits = Limits(
        sq_entries=8,
        cq_entries=8,
        buffer_ring_entries=8,
        buffer_count=8,
        buffer_size=64,
        read_size=32,
        max_active_requests=8,
        max_pending_cancellations=3,
        max_terminal_records=16,
        max_trace_events=128,
        max_workers=2,
        max_orphan_completions=4,
        max_total_bytes=512 * 1024,
    )
    cancellation_runtime = SafeIoUring(
        cancellation_limits, TraceLog(cancellation_limits.max_trace_events)
    )
    try:
        cancellation_handles = [
            cancellation_runtime.submit_read("cancel-pressure", length=32)
            for _ in range(4)
        ]
        for handle in cancellation_handles[:3]:
            handle.cancel("cancel-cap")
        cancellation_cap_rejected = False
        try:
            cancellation_handles[3].cancel("cancel-cap-overflow")
        except CapacityExceeded:
            cancellation_cap_rejected = True
        checks.append(
            check(
                "memory:cancellation_record_cap_rejects_overflow",
                cancellation_cap_rejected and len(cancellation_runtime.cancellations) == 3,
                "fourth pending cancellation record is rejected at cap 3",
                observed={
                    "pending": len(cancellation_runtime.cancellations),
                    "cap": 3,
                    "rejections": cancellation_runtime.cancellations.rejections,
                },
                expected="CapacityExceeded at 3",
            )
        )
        cancellation_shutdown = cancellation_runtime.close("cancel_pressure_exit")
        checks.extend(verify_shutdown(cancellation_shutdown))
    finally:
        if not cancellation_runtime.closed:
            cancellation_runtime.close("cancel_pressure_cleanup")

    buffer_limits = Limits(
        sq_entries=8,
        cq_entries=8,
        buffer_ring_entries=2,
        buffer_count=2,
        buffer_size=64,
        read_size=32,
        max_active_requests=8,
        max_pending_cancellations=8,
        max_terminal_records=16,
        max_trace_events=128,
        max_workers=2,
        max_orphan_completions=4,
        max_total_bytes=512 * 1024,
    )
    buffer_runtime = SafeIoUring(buffer_limits, TraceLog(buffer_limits.max_trace_events))
    try:
        buffer_runtime.submit_read("buffer-pressure", length=32)
        buffer_runtime.submit_read("buffer-pressure", length=32)
        buffer_cap_rejected = False
        try:
            buffer_runtime.submit_read("buffer-pressure", length=32)
        except CapacityExceeded:
            buffer_cap_rejected = True
        checks.append(
            check(
                "memory:registered_buffer_cap_rejects_overflow",
                buffer_cap_rejected
                and buffer_runtime.buffers.leased_count() == 2
                and len(buffer_runtime.active_requests) == 2,
                "third read cannot acquire a registered buffer lease",
                observed={
                    "leased": buffer_runtime.buffers.leased_count(),
                    "buffers": buffer_limits.buffer_count,
                    "active_requests": len(buffer_runtime.active_requests),
                },
                expected="CapacityExceeded at 2 buffers",
            )
        )
        buffer_shutdown = buffer_runtime.close("buffer_pressure_exit")
        checks.extend(verify_shutdown(buffer_shutdown))
    finally:
        if not buffer_runtime.closed:
            buffer_runtime.close("buffer_pressure_cleanup")

    return {
        "name": "memory_and_capacity_pressure",
        "ok": all_passed(checks),
        "checks": checks_to_dicts(checks),
        "evidence": evidence,
    }


def run_thread_stress(
    quick: bool = False,
    workers: Optional[int] = None,
    operations_per_worker: Optional[int] = None,
    seed: int = 79640,
) -> dict[str, Any]:
    if quick:
        worker_count = workers or 4
        operations = operations_per_worker or 60
        delay = (0.0, 0.0)
    else:
        default_limits = Limits()
        worker_count = workers or default_limits.worker_stress_threads
        operations = operations_per_worker or default_limits.worker_stress_operations
        delay = (0.0, 0.00005)

    limits = Limits(
        sq_entries=256,
        cq_entries=512,
        buffer_ring_entries=128,
        buffer_count=128,
        buffer_size=256,
        read_size=128,
        max_active_requests=512,
        max_pending_cancellations=512,
        max_terminal_records=4096,
        max_trace_events=30000,
        max_workers=worker_count + 1,
        max_orphan_completions=256,
        max_total_bytes=32 * 1024 * 1024,
        worker_stress_threads=worker_count,
        worker_stress_operations=operations,
    )
    runtime = SafeIoUring(limits, TraceLog(limits.max_trace_events))
    driver = ThreadedKernelDriver(runtime, seed=seed, read_delay_s=delay)
    outcomes: list[dict[str, Any]] = []
    worker_errors: list[str] = []
    capacity_rejections = 0
    outcome_lock = threading.Lock()

    def worker_main(worker_index: int) -> None:
        worker_id = f"stress-worker-{worker_index}"
        rng = random.Random(seed * 1009 + worker_index)
        try:
            for operation_index in range(operations):
                handle = None
                for _attempt in range(30):
                    try:
                        handle = runtime.submit_read(worker_id, length=128)
                        break
                    except CapacityExceeded:
                        with outcome_lock:
                            capacity_rejections += 1
                        time.sleep(0.002)
                if handle is None:
                    raise RuntimeError("submit retries exhausted")

                if rng.random() < 0.20:
                    handle.cancel(
                        f"thread-stress-cancel-{worker_index}-{operation_index}"
                    )
                result = handle.wait(timeout=15.0)
                with outcome_lock:
                    outcomes.append(
                        {
                            "token": result.request_token,
                            "request_id": result.request_id,
                            "status": result.status,
                            "ok": result.ok,
                            "bid": result.bid,
                            "incarnation": result.buffer_incarnation,
                            "payload_request_id": _payload_request_id(result.data),
                            "worker": worker_id,
                        }
                    )

            runtime.deregister_worker(worker_id, "thread-stress-worker-exit")
        except BaseException as exc:  # pragma: no cover - failure path reported
            with outcome_lock:
                worker_errors.append(f"{worker_id}: {exc!r}")

    threads = [
        threading.Thread(
            target=worker_main, name=f"io-stress-{index}", args=(index,), daemon=True
        )
        for index in range(worker_count)
    ]
    driver.start()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60.0)
    alive_workers = [thread.name for thread in threads if thread.is_alive()]

    idle_before_stop = runtime.wait_idle(timeout=15.0)
    driver.stop(timeout=10.0)
    runtime.drain_cq()
    checks = verify_runtime(runtime)

    tokens = [outcome["token"] for outcome in outcomes]
    identity_bad: list[dict[str, Any]] = []
    for outcome in outcomes:
        if outcome["status"] == RequestStatus.COMPLETED:
            if not outcome["ok"] or outcome["payload_request_id"] != outcome["request_id"]:
                identity_bad.append(outcome)
        elif outcome["status"] in RequestStatus.NON_DELIVERING_TERMINAL:
            if outcome["ok"] or outcome["payload_request_id"] is not None:
                identity_bad.append(outcome)
        else:
            identity_bad.append(outcome)

    completed_outcomes = sum(
        1 for outcome in outcomes if outcome["status"] == RequestStatus.COMPLETED
    )
    cancelled_outcomes = len(outcomes) - completed_outcomes
    checks.append(
        check(
            "threads:operation_count_and_unique_tokens",
            len(outcomes) == worker_count * operations
            and len(set(tokens)) == len(tokens),
            "every threaded operation returned one unique handle outcome",
            observed={
                "outcomes": len(outcomes),
                "expected": worker_count * operations,
                "unique_tokens": len(set(tokens)),
            },
            expected=worker_count * operations,
        )
    )
    checks.append(
        check(
            "threads:no_worker_or_kernel_errors",
            not worker_errors and not alive_workers and not driver.errors,
            "all real worker/kernel threads finished without exceptions or timeouts",
            observed={
                "worker_errors": worker_errors,
                "alive_workers": alive_workers,
                "driver_errors": [repr(error) for error in driver.errors],
            },
            expected=[],
        )
    )
    checks.append(
        check(
            "threads:outcome_payload_identity",
            not identity_bad,
            "successful threaded reads carry their own request identity; cancels carry none",
            observed={"bad_outcomes": identity_bad[:5], "bad_count": len(identity_bad)},
            expected=[],
        )
    )
    checks.append(
        check(
            "threads:idle_before_driver_stop",
            idle_before_stop,
            "shared runtime drained all threaded associations before shutdown",
            observed=idle_before_stop,
            expected=True,
        )
    )

    snapshot = runtime.resource_snapshot()
    shutdown = runtime.close("thread_stress_process_exit")
    checks.extend(verify_shutdown(shutdown))
    ok = (
        all_passed(checks)
        and not worker_errors
        and not alive_workers
        and not driver.errors
    )
    return {
        "name": "real_thread_contention_stress",
        "ok": ok,
        "quick": quick,
        "worker_count": worker_count,
        "operations_per_worker": operations,
        "total_operations": worker_count * operations,
        "completed_outcomes": completed_outcomes,
        "cancelled_outcomes": cancelled_outcomes,
        "capacity_retry_rejections": capacity_rejections,
        "checks": checks_to_dicts(checks),
        "counters": snapshot["counters"],
        "resource_high_water": {
            "sq": snapshot["submission_ring"]["high_water_mark"],
            "cq": snapshot["completion_ring"]["high_water_mark"],
            "buffer_ring": snapshot["buffer_ring"]["high_water_mark"],
            "active_requests": snapshot["active_requests"]["high_water_mark"],
            "pending_cancellations": snapshot["pending_cancellations"]["high_water_mark"],
            "terminal_requests": snapshot["terminal_requests"]["high_water_mark"],
            "trace": snapshot["trace"]["high_water_mark"],
            "estimated_total_bytes": snapshot["estimated_total_bytes"],
            "memory_limit_bytes": snapshot["memory_limit_bytes"],
            "within_memory_limit": snapshot["within_memory_limit"],
        },
        "shutdown_remaining_slots": shutdown["remaining_ring_slots"],
    }


def run_all_scenarios(trace_path: Optional[str | Path] = "artifacts/trace.jsonl") -> dict[str, Any]:
    canonical = run_canonical_campaign(trace_path)
    wrap = run_ring_wrap_campaign()
    stress = run_thread_stress(quick=True)
    pressure = run_memory_pressure()
    naive = run_naive_control()
    slo = evaluate_slo()
    ok = all(
        [
            canonical["ok"],
            wrap["ok"],
            stress["ok"],
            pressure["ok"],
            naive["control_reproduction_ok"],
            slo["passed"],
        ]
    )
    return {
        "ok": ok,
        "canonical": canonical,
        "ring_wrap": wrap,
        "thread_stress": stress,
        "memory_pressure": pressure,
        "naive_control": naive,
        "slo": slo,
    }
