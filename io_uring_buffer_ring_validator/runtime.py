"""Thread-safe safe io_uring buffer-ring protocol reference."""

from __future__ import annotations

import struct
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .bounded import BoundedMap, BoundedRing, TraceLog
from .buffers import RegisteredBufferPool
from .errors import (
    CapacityExceeded,
    InvalidProtocolError,
    RingFullError,
    ShutdownInProgressError,
    UnknownRequestError,
)
from .models import (
    CancellationRecord,
    CancellationStatus,
    Completion,
    CqeKind,
    Limits,
    RequestRecord,
    RequestResult,
    RequestStatus,
    Submission,
    WorkerRegistration,
)
from .payload import parse_payload
from .rings import SequenceRing

ECANCELED = 125


@dataclass
class RuntimeCounters:
    submitted: int = 0
    cancel_requested: int = 0
    cqe_published: int = 0
    cqe_processed: int = 0
    completed: int = 0
    cancelled: int = 0
    exit_cancelled: int = 0
    failed: int = 0
    late_after_cancel: int = 0
    duplicate_cqe: int = 0
    orphan_cqe: int = 0
    buffer_mismatch: int = 0
    payload_mismatch: int = 0
    ring_full: int = 0
    capacity_rejections: int = 0
    worker_exits: int = 0

    def to_dict(self) -> dict[str, int]:
        return dict(self.__dict__)


@dataclass
class CancelResult:
    ok: bool
    changed: bool
    request_token: str
    cancel_token: Optional[str]
    terminal_state: Optional[str]
    message: str


class RequestHandle:
    """A local handle to one request's unique terminal result."""

    def __init__(self, runtime: "SafeIoUring", record: RequestRecord) -> None:
        self._runtime = runtime
        self._record = record
        self.token = record.token
        self.request_id = record.request_id

    @property
    def done(self) -> bool:
        return self._record.event.is_set()

    @property
    def result(self) -> Optional[RequestResult]:
        return self._record.result

    def wait(self, timeout: Optional[float] = None) -> RequestResult:
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._record.event.is_set():
            self._runtime.drain_cq(max_events=64)
            remaining: Optional[float] = None
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"request {self.token} did not reach a terminal state"
                    )
            self._record.event.wait(
                timeout=0.01 if remaining is None else min(0.01, remaining)
            )
        result = self._record.result
        if result is None:
            raise InvalidProtocolError(f"request {self.token} completed without result")
        return result

    def cancel(self, reason: str = "caller_cancel") -> CancelResult:
        return self._runtime.cancel_request(self.token, reason)


class SafeIoUring:
    """Shared SQ/CQ runtime with identity-bound buffer leases.

    The lock models the memory-ordering and atomic publication boundary of a
    shared io_uring implementation.  Ring sequences are monotonic and wrap
    with mask plus slot tags; request tokens and buffer incarnations are never
    reused while an association can still receive an event.
    """

    def __init__(
        self,
        limits: Optional[Limits] = None,
        trace: Optional[TraceLog] = None,
        clock_ns: Optional[Callable[[], int]] = None,
    ) -> None:
        self.limits = limits or Limits()
        self.limits.validate()
        self._clock_ns = clock_ns or time.monotonic_ns
        self._lock = threading.RLock()
        self.sq = SequenceRing[Submission]("submission_queue", self.limits.sq_entries)
        self.cq = SequenceRing[Completion]("completion_queue", self.limits.cq_entries)
        self.buffers = RegisteredBufferPool(self.limits)
        self.workers = BoundedMap[WorkerRegistration](
            "workers", self.limits.max_workers
        )
        self.active_requests = BoundedMap[RequestRecord](
            "active_unresolved_requests", self.limits.max_active_requests
        )
        self.cancellations = BoundedMap[CancellationRecord](
            "pending_cancellation_records",
            self.limits.max_pending_cancellations,
        )
        self.terminal_requests = BoundedMap[RequestRecord](
            "terminal_request_records",
            self.limits.max_terminal_records,
            evict_oldest=True,
        )
        self.cancellation_audit = BoundedRing[CancellationRecord](
            "cancellation_audit", self.limits.max_pending_cancellations
        )
        self.orphan_completions = BoundedRing[Completion](
            "orphan_completions", self.limits.max_orphan_completions
        )
        self.protocol_violations = BoundedRing[dict[str, Any]](
            "protocol_violations", self.limits.max_orphan_completions
        )
        self.trace = trace if trace is not None else TraceLog(self.limits.max_trace_events)
        self.counters = RuntimeCounters()
        self._request_seq = 0
        self._cancel_seq = 0
        self._cqe_seq = 0
        self.closed = False
        self.close_report: Optional[dict[str, Any]] = None

    def _now_ns(self) -> int:
        return int(self._clock_ns())

    def _trace(self, category: str, message: str, **details: Any) -> None:
        self.trace.event(category, message, **details)

    def _ensure_open_locked(self) -> None:
        if self.closed:
            raise ShutdownInProgressError("io_uring runtime is closed")

    def register_worker(
        self, worker_id: str, name: Optional[str] = None
    ) -> WorkerRegistration:
        with self._lock:
            self._ensure_open_locked()
            existing = self.workers.get(worker_id)
            if existing is not None:
                return existing
            worker = WorkerRegistration(
                worker_id=worker_id,
                name=name or worker_id,
                started_ns=self._now_ns(),
            )
            self.workers.add(worker_id, worker)
            self._trace("worker_registered", "worker registered", worker=worker_id)
            return worker

    def _ensure_worker_locked(self, worker_id: str) -> WorkerRegistration:
        worker = self.workers.get(worker_id)
        if worker is None:
            worker = WorkerRegistration(
                worker_id=worker_id,
                name=worker_id,
                started_ns=self._now_ns(),
            )
            self.workers.add(worker_id, worker)
            self._trace("worker_registered", "worker auto-registered", worker=worker_id)
        return worker

    def submit_read(
        self,
        worker_id: str = "worker-0",
        length: Optional[int] = None,
        seed: int = 0,
    ) -> RequestHandle:
        length = self.limits.read_size if length is None else length
        if not isinstance(length, int) or length <= 0:
            raise ValueError("length must be a positive integer")
        if length > self.limits.buffer_size:
            raise ValueError("length exceeds registered buffer size")

        with self._lock:
            self._ensure_open_locked()
            worker = self._ensure_worker_locked(worker_id)
            self._request_seq += 1
            request_id = self._request_seq
            token = f"REQ-{request_id:08d}"
            record = RequestRecord(
                token=token,
                request_id=request_id,
                worker_id=worker_id,
                length=length,
                created_ns=self._now_ns(),
            )
            try:
                self.active_requests.add(token, record)
            except CapacityExceeded:
                self.counters.capacity_rejections += 1
                raise

            try:
                lease = self.buffers.acquire(token, worker_id)
            except CapacityExceeded:
                self.active_requests.pop(token)
                self.counters.capacity_rejections += 1
                raise

            record.bid = lease.bid
            record.buffer_incarnation = lease.incarnation
            record.lease_token = lease.token
            sqe = Submission(
                sqe_id=f"SQE-{self.sq.total_pushed + 1:08d}",
                opcode="READ",
                user_data=token,
                created_ns=self._now_ns(),
                request_token=token,
                worker_id=worker_id,
                bid=lease.bid,
                buffer_incarnation=lease.incarnation,
            )
            try:
                sq_seq = self.sq.push(sqe)
            except RingFullError:
                self.buffers.release(lease.token)
                self.active_requests.pop(token)
                self.counters.ring_full += 1
                raise

            record.state = RequestStatus.QUEUED
            record.queued_ns = self._now_ns()
            worker.submitted += 1
            self.counters.submitted += 1
            self._trace(
                "sqe_submitted",
                "read submission enqueued",
                request=token,
                request_id=request_id,
                worker=worker_id,
                bid=lease.bid,
                buffer_incarnation=lease.incarnation,
                sq_seq=sq_seq,
                sq_used=self.sq.used,
            )
            return RequestHandle(self, record)

    def pop_sqe(self) -> Optional[Submission]:
        with self._lock:
            if self.sq.used == 0:
                return None
            sqe, sequence = self.sq.pop()
            self._trace(
                "sqe_consumed",
                "submission consumed by kernel model",
                sqe_id=sqe.sqe_id,
                opcode=sqe.opcode,
                user_data=sqe.user_data,
                sq_seq=sequence,
            )
            return sqe

    def publish_completion(self, cqe: Completion) -> Completion:
        with self._lock:
            if not cqe.cqe_id:
                cqe.cqe_id = f"CQE-{self._cqe_seq + 1:08d}"
            ring_seq = self.cq.push(cqe)
            self._cqe_seq += 1
            cqe.event_seq = self._cqe_seq
            cqe.ring_seq = ring_seq
            self.counters.cqe_published += 1
            self._trace(
                "cqe_published",
                "completion published to CQ ring",
                cqe_id=cqe.cqe_id,
                event_seq=cqe.event_seq,
                ring_seq=ring_seq,
                kind=cqe.kind,
                user_data=cqe.user_data,
                res=cqe.res,
                bid=cqe.bid,
                cq_used=self.cq.used,
            )
            return cqe

    def drain_cq(self, max_events: Optional[int] = None) -> int:
        processed = 0
        with self._lock:
            while self.cq.used > 0:
                if max_events is not None and processed >= max_events:
                    break
                cqe, _sequence = self.cq.pop()
                processed += 1
                self.counters.cqe_processed += 1
                self._dispatch_completion_locked(cqe)
        return processed

    def get_result(self, token: str) -> Optional[RequestResult]:
        with self._lock:
            record = self.active_requests.get(token) or self.terminal_requests.get(token)
            return record.result if record is not None else None

    def cancel_request(
        self,
        token: str,
        reason: str = "caller_cancel",
        *,
        exit_cancelled: bool = False,
    ) -> CancelResult:
        with self._lock:
            record = self.active_requests.get(token)
            if record is None:
                tombstone = self.terminal_requests.get(token)
                if tombstone is not None and tombstone.result is not None:
                    return CancelResult(
                        ok=True,
                        changed=False,
                        request_token=token,
                        cancel_token=tombstone.cancel_token,
                        terminal_state=tombstone.terminal_state,
                        message="request already terminal",
                    )
                raise UnknownRequestError(f"unknown request token {token}")

            if record.terminal_state is not None:
                return CancelResult(
                    ok=True,
                    changed=False,
                    request_token=token,
                    cancel_token=record.cancel_token,
                    terminal_state=record.terminal_state,
                    message="request already reached an effective terminal state",
                )

            if record.cancel_token is not None:
                return CancelResult(
                    ok=True,
                    changed=False,
                    request_token=token,
                    cancel_token=record.cancel_token,
                    terminal_state=None,
                    message="cancellation already requested",
                )

            self._cancel_seq += 1
            cancel_token = f"CAN-{self._cancel_seq:08d}"
            cancellation = CancellationRecord(
                cancel_token=cancel_token,
                request_token=token,
                request_id=record.request_id,
                worker_id=record.worker_id,
                reason=reason,
                created_ns=self._now_ns(),
            )
            self.cancellations.add(cancel_token, cancellation)
            record.cancel_token = cancel_token
            record.state = RequestStatus.CANCEL_REQUESTED
            self._terminate_cancelled_locked(
                record, reason, exit_cancelled=exit_cancelled
            )

            cancel_sqe = Submission(
                sqe_id=f"SQE-{self.sq.total_pushed + 1:08d}",
                opcode="CANCEL",
                user_data=cancel_token,
                created_ns=self._now_ns(),
                worker_id=record.worker_id,
                cancel_token=cancel_token,
                target_token=token,
                target_request_id=record.request_id,
            )
            try:
                self.sq.push(cancel_sqe)
            except RingFullError:
                self.counters.ring_full += 1
                self._trace(
                    "cancel_sqe_backpressure",
                    "cancel SQE could not enter full SQ; cancellation fence remains authoritative",
                    cancel=cancel_token,
                    request=token,
                )

            self.counters.cancel_requested += 1
            worker = self.workers.get(record.worker_id)
            if worker is not None:
                worker.cancelled += 1
            self._trace(
                "cancel_requested",
                "cancellation fence installed; late completion remains fenced",
                cancel=cancel_token,
                request=token,
                reason=reason,
                bid=record.bid,
                buffer_incarnation=record.buffer_incarnation,
            )
            return CancelResult(
                ok=True,
                changed=True,
                request_token=token,
                cancel_token=cancel_token,
                terminal_state=record.terminal_state,
                message="cancellation is the unique effective terminal; buffer remains draining",
            )

    def deregister_worker(self, worker_id: str, reason: str = "thread_exit") -> bool:
        with self._lock:
            worker = self.workers.get(worker_id)
            if worker is None:
                return False
            worker.exited = True
            worker.exited_ns = self._now_ns()
            tokens = [
                record.token
                for record in self.active_requests.values()
                if record.worker_id == worker_id and record.terminal_state is None
            ]
            for token in tokens:
                self.cancel_request(
                    token,
                    reason=f"{reason}:{worker_id}",
                    exit_cancelled=True,
                )
            self.workers.pop(worker_id)
            self.counters.worker_exits += 1
            self._trace(
                "worker_exited",
                "worker deregistered and its active requests fenced",
                worker=worker_id,
                cancelled_requests=len(tokens),
            )
            return True

    def wait_idle(self, timeout: float = 5.0, poll_interval: float = 0.002) -> bool:
        deadline = time.monotonic() + timeout
        while True:
            self.drain_cq()
            with self._lock:
                idle = (
                    len(self.active_requests) == 0
                    and self.sq.used == 0
                    and self.cq.used == 0
                    and self.buffers.leased_count() == 0
                    and len(self.cancellations) == 0
                )
            if idle:
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(poll_interval)

    def close(self, reason: str = "process_exit") -> dict[str, Any]:
        with self._lock:
            if self.closed:
                return self.close_report or self.resource_snapshot()
            self.closed = True

            for record in list(self.active_requests.values()):
                if record.terminal_state is None:
                    self._terminate_cancelled_locked(
                        record, f"{reason}:cancel-all", exit_cancelled=True
                    )

            while self.cq.used > 0:
                cqe, _sequence = self.cq.pop()
                self.counters.cqe_processed += 1
                self._dispatch_completion_locked(cqe)

            for record in list(self.active_requests.values()):
                if record.terminal_state in RequestStatus.NON_DELIVERING_TERMINAL:
                    self._reconcile_cancelled_without_cqe_locked(record, reason)
                elif record.terminal_state == RequestStatus.COMPLETED:
                    self._reap_to_terminal_locked(record)

            for worker in self.workers.values():
                worker.exited = True
                worker.exited_ns = self._now_ns()
            self.workers.clear()
            self.cancellations.clear()
            self.sq.clear()
            self.cq.clear()
            self.buffers.force_deregister_all()
            self.close_report = self.resource_snapshot()
            self.close_report["shutdown_reason"] = reason
            self.close_report["remaining_ring_slots"] = (
                self.sq.snapshot()["occupied_physical_slots"]
                + self.cq.snapshot()["occupied_physical_slots"]
                + self.buffers.descriptor_ring.snapshot()["occupied_physical_slots"]
            )
            self.close_report["remaining_leased_buffers"] = 0
            self._trace(
                "runtime_closed",
                "all rings cleared and registered buffers deregistered",
                reason=reason,
                remaining_ring_slots=self.close_report["remaining_ring_slots"],
            )
            return self.close_report

    def resource_snapshot(self) -> dict[str, Any]:
        with self._lock:
            ring_bytes = (
                self.sq.estimated_bytes()
                + self.cq.estimated_bytes()
                + self.buffers.descriptor_ring.estimated_bytes()
            )
            maps_bytes = (
                self.workers.current_bytes
                + self.active_requests.current_bytes
                + self.cancellations.current_bytes
                + self.terminal_requests.current_bytes
                + self.cancellation_audit.current_bytes
                + self.orphan_completions.current_bytes
                + self.protocol_violations.current_bytes
                + self.trace.ring.current_bytes
            )
            buffer_snapshot = self.buffers.snapshot()
            total_bytes = int(
                buffer_snapshot["total_estimated_bytes"] + ring_bytes + maps_bytes
            )
            return {
                "limits": self.limits.__dict__,
                "closed": self.closed,
                "counters": self.counters.to_dict(),
                "submission_ring": self.sq.snapshot(),
                "completion_ring": self.cq.snapshot(),
                "buffer_ring": self.buffers.descriptor_ring.snapshot(),
                "registered_buffers": buffer_snapshot,
                "workers": self.workers.snapshot(),
                "active_requests": self.active_requests.snapshot(),
                "pending_cancellations": self.cancellations.snapshot(),
                "terminal_requests": self.terminal_requests.snapshot(),
                "cancellation_audit": self.cancellation_audit.snapshot(),
                "orphan_completions": self.orphan_completions.snapshot(),
                "protocol_violations": self.protocol_violations.snapshot(),
                "trace": self.trace.snapshot(),
                "ring_state_estimated_bytes": ring_bytes,
                "registry_estimated_bytes": maps_bytes,
                "estimated_total_bytes": total_bytes,
                "memory_limit_bytes": self.limits.max_total_bytes,
                "within_memory_limit": total_bytes <= self.limits.max_total_bytes,
            }

    def add_protocol_violation(self, code: str, detail: str, **observed: Any) -> None:
        violation = {
            "code": code,
            "detail": detail,
            "observed": observed,
            "ns": self._now_ns(),
        }
        self.protocol_violations.append(violation)
        self._trace("protocol_violation", code, **violation)

    def _terminate_cancelled_locked(
        self, record: RequestRecord, reason: str, exit_cancelled: bool
    ) -> None:
        if record.terminal_state is not None:
            return
        now = self._now_ns()
        status = (
            RequestStatus.EXIT_CANCELLED
            if exit_cancelled
            else RequestStatus.CANCELLED
        )
        record.terminal_state = status
        record.state = status
        record.terminal_ns = now
        record.exit_cancelled = exit_cancelled
        record.result = RequestResult(
            request_token=record.token,
            request_id=record.request_id,
            status=status,
            ok=False,
            data=None,
            bid=record.bid,
            buffer_incarnation=record.buffer_incarnation,
            latency_ns=now - record.created_ns,
            delivered_ns=now,
            reason=reason,
        )
        record.data_delivered = False
        record.event.set()
        self.buffers.mark_draining(record.lease_token)
        if exit_cancelled:
            self.counters.exit_cancelled += 1
        else:
            self.counters.cancelled += 1
        self._trace(
            "request_terminal",
            "request reached unique cancellation terminal",
            request=record.token,
            terminal=status,
            reason=reason,
            buffer_still_pinned=record.lease_token is not None,
        )

    def _reap_to_terminal_locked(self, record: RequestRecord) -> None:
        self.active_requests.pop(record.token)
        self.terminal_requests.add(record.token, record)

    def _reconcile_cancelled_without_cqe_locked(
        self, record: RequestRecord, reason: str
    ) -> None:
        if record.cancel_token is not None:
            cancellation = self.cancellations.pop(record.cancel_token)
            if cancellation is not None:
                cancellation.status = CancellationStatus.EXIT_RECONCILED
                cancellation.reconciled_ns = self._now_ns()
                self.cancellation_audit.append(cancellation)
        self.buffers.release(record.lease_token)
        self._reap_to_terminal_locked(record)
        self._trace(
            "cancellation_exit_reconciled",
            "shutdown reconciled cancellation without another target CQE",
            request=record.token,
            reason=reason,
        )

    def _dispatch_completion_locked(self, cqe: Completion) -> None:
        self._trace(
            "cqe_dispatched",
            "CQE dispatched to identity router",
            cqe_id=cqe.cqe_id,
            event_seq=cqe.event_seq,
            kind=cqe.kind,
            user_data=cqe.user_data,
            res=cqe.res,
        )

        if cqe.kind == CqeKind.CANCEL_ACK:
            cancel_token = cqe.cancel_token or cqe.user_data
            cancellation = self.cancellations.get(cancel_token)
            if cancellation is not None:
                cancellation.ack_res = cqe.res
                cancellation.status = CancellationStatus.ACKED
            return

        token = cqe.request_token or cqe.user_data
        record = self.active_requests.get(token)
        if record is None:
            tombstone = self.terminal_requests.get(token)
            if tombstone is not None:
                tombstone.duplicate_cqe_count += 1
                self.counters.duplicate_cqe += 1
                self._trace(
                    "duplicate_cqe",
                    "CQE for already reaped terminal request ignored",
                    request=token,
                    cqe_id=cqe.cqe_id,
                )
                return
            self.orphan_completions.append(cqe)
            self.counters.orphan_cqe += 1
            self.add_protocol_violation(
                "ORPHAN_CQE",
                "completion has no request identity",
                cqe_id=cqe.cqe_id,
            )
            return

        if cqe.bid is not None and (
            cqe.bid != record.bid
            or (
                cqe.buffer_incarnation is not None
                and cqe.buffer_incarnation != record.buffer_incarnation
            )
        ):
            record.buffer_mismatch_count += 1
            self.counters.buffer_mismatch += 1
            self.add_protocol_violation(
                "BUFFER_IDENTITY_MISMATCH",
                "CQE buffer identity does not match the bound lease",
                request=token,
                expected_bid=record.bid,
                expected_incarnation=record.buffer_incarnation,
                actual_bid=cqe.bid,
                actual_incarnation=cqe.buffer_incarnation,
                cqe_id=cqe.cqe_id,
            )
            self._fail_record_locked(
                record, f"buffer identity mismatch in CQE {cqe.cqe_id}"
            )
            return

        if record.terminal_state is None:
            self._complete_first_cqe_locked(record, cqe)
        else:
            self._handle_late_cqe_for_terminal_record_locked(record, cqe)

    def _complete_first_cqe_locked(
        self, record: RequestRecord, cqe: Completion
    ) -> None:
        now = self._now_ns()
        if cqe.res < 0:
            if -cqe.res == ECANCELED:
                self._terminate_cancelled_locked(
                    record, f"kernel cancellation CQE res={cqe.res}", exit_cancelled=False
                )
                self.buffers.release(record.lease_token)
                self._reap_to_terminal_locked(record)
                return
            record.terminal_state = RequestStatus.FAILED
            record.state = RequestStatus.FAILED
            record.terminal_ns = now
            record.result = RequestResult(
                request_token=record.token,
                request_id=record.request_id,
                status=RequestStatus.FAILED,
                ok=False,
                data=None,
                bid=record.bid,
                buffer_incarnation=record.buffer_incarnation,
                latency_ns=now - record.created_ns,
                delivered_ns=now,
                reason=f"kernel_error:{cqe.res}",
            )
            record.event.set()
            self.counters.failed += 1
            self.buffers.release(record.lease_token)
            self._reap_to_terminal_locked(record)
            self._trace(
                "request_failed",
                "request reached unique failed terminal",
                request=record.token,
                res=cqe.res,
            )
            return

        payload = bytes(cqe.payload or b"")
        try:
            header = parse_payload(payload)
            expected_token_tag = record.token.encode("utf-8")[:64]
            if header.request_id != record.request_id:
                raise ValueError(
                    f"payload request id {header.request_id} != {record.request_id}"
                )
            if header.token_tag != expected_token_tag:
                raise ValueError("payload token tag does not match request token")
        except (ValueError, struct.error) as exc:
            record.buffer_mismatch_count += 1
            self.counters.payload_mismatch += 1
            self.add_protocol_violation(
                "PAYLOAD_IDENTITY_MISMATCH",
                "completed payload does not carry the request identity",
                request=record.token,
                cqe_id=cqe.cqe_id,
                error=str(exc),
            )
            self._fail_record_locked(
                record, f"payload identity validation failed: {exc}"
            )
            return

        record.terminal_state = RequestStatus.COMPLETED
        record.state = RequestStatus.COMPLETED
        record.terminal_ns = now
        record.data_delivered = True
        record.result = RequestResult(
            request_token=record.token,
            request_id=record.request_id,
            status=RequestStatus.COMPLETED,
            ok=True,
            data=payload,
            bid=record.bid,
            buffer_incarnation=record.buffer_incarnation,
            latency_ns=now - record.created_ns,
            delivered_ns=now,
        )
        record.event.set()
        self.counters.completed += 1
        self.buffers.release(record.lease_token)
        self._reap_to_terminal_locked(record)
        self._trace(
            "business_result_delivered",
            "validated payload delivered exactly once",
            request=record.token,
            request_id=record.request_id,
            bid=record.bid,
            buffer_incarnation=record.buffer_incarnation,
            payload_bytes=len(payload),
            payload_prefix=payload[:16].hex(),
            cqe_id=cqe.cqe_id,
        )

    def _handle_late_cqe_for_terminal_record_locked(
        self, record: RequestRecord, cqe: Completion
    ) -> None:
        record.late_cqe_count += 1
        if record.terminal_state in RequestStatus.NON_DELIVERING_TERMINAL:
            if cqe.payload is not None:
                record.late_payload_discarded += 1
            self.counters.late_after_cancel += 1
            self._trace(
                "late_completion_discarded",
                "late CQE for cancelled terminal request never reaches business data",
                request=record.token,
                terminal=record.terminal_state,
                cqe_id=cqe.cqe_id,
                res=cqe.res,
                payload_bytes=len(cqe.payload or b""),
                bid=cqe.bid,
            )
            if record.cancel_token is not None:
                cancellation = self.cancellations.pop(record.cancel_token)
                if cancellation is not None:
                    cancellation.late_cqe_seen = True
                    cancellation.late_cqe_id = cqe.cqe_id
                    cancellation.status = CancellationStatus.LATE_CQE_SEEN
                    cancellation.reconciled_ns = self._now_ns()
                    self.cancellation_audit.append(cancellation)
            self.buffers.release(record.lease_token)
            self._reap_to_terminal_locked(record)
            return

        record.duplicate_cqe_count += 1
        self.counters.duplicate_cqe += 1
        self._trace(
            "duplicate_terminal_cqe",
            "second CQE for completed request ignored",
            request=record.token,
            cqe_id=cqe.cqe_id,
        )

    def _fail_record_locked(self, record: RequestRecord, reason: str) -> None:
        if record.terminal_state is not None:
            return
        now = self._now_ns()
        record.terminal_state = RequestStatus.FAILED
        record.state = RequestStatus.FAILED
        record.terminal_ns = now
        record.result = RequestResult(
            request_token=record.token,
            request_id=record.request_id,
            status=RequestStatus.FAILED,
            ok=False,
            data=None,
            bid=record.bid,
            buffer_incarnation=record.buffer_incarnation,
            latency_ns=now - record.created_ns,
            delivered_ns=now,
            reason=reason,
        )
        record.event.set()
        self.counters.failed += 1
        self.buffers.release(record.lease_token)
        self._reap_to_terminal_locked(record)
