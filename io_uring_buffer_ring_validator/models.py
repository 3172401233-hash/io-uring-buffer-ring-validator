"""Immutable-ish domain models and bounded resource configuration."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Optional


class RequestStatus:
    NEW = "new"
    QUEUED = "queued"
    SUBMITTED = "submitted"
    IN_FLIGHT = "in_flight"
    CANCEL_REQUESTED = "cancel_requested"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    EXIT_CANCELLED = "exit_cancelled"

    TERMINAL = frozenset(
        {COMPLETED, CANCELLED, FAILED, EXIT_CANCELLED}
    )
    NON_DELIVERING_TERMINAL = frozenset({CANCELLED, EXIT_CANCELLED, FAILED})


class BufferStatus:
    FREE = "free"
    LEASED = "leased"
    DRAINING = "draining"
    DEREGISTERED = "deregistered"


class CancellationStatus:
    REQUESTED = "requested"
    ACKED = "acked"
    LATE_CQE_SEEN = "late_cqe_seen"
    EXIT_RECONCILED = "exit_reconciled"


class CqeKind:
    READ = "read"
    CANCEL_ACK = "cancel_ack"


@dataclass(frozen=True)
class Limits:
    """Hard caps. Ring capacities must be powers of two."""

    sq_entries: int = 128
    cq_entries: int = 256
    buffer_ring_entries: int = 128
    buffer_count: int = 32
    buffer_size: int = 4096
    read_size: int = 256
    max_active_requests: int = 256
    max_pending_cancellations: int = 256
    max_terminal_records: int = 1024
    max_trace_events: int = 4096
    max_workers: int = 16
    max_orphan_completions: int = 256
    max_total_bytes: int = 16 * 1024 * 1024
    worker_stress_threads: int = 8
    worker_stress_operations: int = 180

    def validate(self) -> None:
        positive = {
            "sq_entries": self.sq_entries,
            "cq_entries": self.cq_entries,
            "buffer_ring_entries": self.buffer_ring_entries,
            "buffer_count": self.buffer_count,
            "buffer_size": self.buffer_size,
            "read_size": self.read_size,
            "max_active_requests": self.max_active_requests,
            "max_pending_cancellations": self.max_pending_cancellations,
            "max_terminal_records": self.max_terminal_records,
            "max_trace_events": self.max_trace_events,
            "max_workers": self.max_workers,
            "max_orphan_completions": self.max_orphan_completions,
            "max_total_bytes": self.max_total_bytes,
        }
        for name, value in positive.items():
            if value <= 0:
                raise ValueError(f"{name} must be positive")
        for name in ("sq_entries", "cq_entries", "buffer_ring_entries"):
            value = getattr(self, name)
            if value & (value - 1):
                raise ValueError(f"{name} must be a power of two")
        if self.read_size > self.buffer_size:
            raise ValueError("read_size cannot exceed buffer_size")
        if self.buffer_ring_entries < self.buffer_count:
            raise ValueError("buffer ring must be able to hold one descriptor per buffer")


@dataclass
class WorkerRegistration:
    worker_id: str
    name: str
    started_ns: int
    exited: bool = False
    exited_ns: Optional[int] = None
    submitted: int = 0
    cancelled: int = 0


@dataclass
class BufferDescriptor:
    bid: int
    length: int
    address: int
    registered_generation: int = 1


@dataclass
class BufferLease:
    token: str
    bid: int
    incarnation: int
    request_token: str
    worker_id: str
    acquired_ns: int
    length: int


@dataclass
class RegisteredBuffer:
    bid: int
    capacity: int
    payload: bytearray
    incarnation: int = 1
    state: str = BufferStatus.FREE
    lease_token: Optional[str] = None

    def estimated_bytes(self) -> int:
        return self.capacity + len(self.payload) + 96


@dataclass
class Submission:
    sqe_id: str
    opcode: str
    user_data: str
    created_ns: int
    request_token: Optional[str] = None
    worker_id: Optional[str] = None
    bid: Optional[int] = None
    buffer_incarnation: Optional[int] = None
    cancel_token: Optional[str] = None
    target_token: Optional[str] = None
    target_request_id: Optional[int] = None


@dataclass
class Completion:
    cqe_id: str
    kind: str
    user_data: str
    res: int
    created_ns: int
    request_token: Optional[str] = None
    cancel_token: Optional[str] = None
    bid: Optional[int] = None
    buffer_incarnation: Optional[int] = None
    payload: Optional[bytes] = None
    event_seq: Optional[int] = None
    ring_seq: Optional[int] = None


@dataclass
class RequestResult:
    request_token: str
    request_id: int
    status: str
    ok: bool
    data: Optional[bytes]
    bid: Optional[int]
    buffer_incarnation: Optional[int]
    latency_ns: Optional[int] = None
    delivered_ns: Optional[int] = None
    reason: Optional[str] = None


@dataclass
class RequestRecord:
    token: str
    request_id: int
    worker_id: str
    length: int
    created_ns: int
    bid: Optional[int] = None
    buffer_incarnation: Optional[int] = None
    lease_token: Optional[str] = None
    state: str = RequestStatus.NEW
    terminal_state: Optional[str] = None
    result: Optional[RequestResult] = None
    event: threading.Event = field(default_factory=threading.Event)
    cancel_token: Optional[str] = None
    queued_ns: Optional[int] = None
    submitted_ns: Optional[int] = None
    terminal_ns: Optional[int] = None
    late_cqe_count: int = 0
    duplicate_cqe_count: int = 0
    buffer_mismatch_count: int = 0
    data_delivered: bool = False
    late_payload_discarded: int = 0
    exit_cancelled: bool = False

    def estimated_bytes(self) -> int:
        size = 256
        if self.result is not None and self.result.data is not None:
            size += len(self.result.data)
        return size


@dataclass
class CancellationRecord:
    cancel_token: str
    request_token: str
    request_id: int
    worker_id: str
    reason: str
    created_ns: int
    status: str = CancellationStatus.REQUESTED
    ack_res: Optional[int] = None
    late_cqe_seen: bool = False
    late_cqe_id: Optional[str] = None
    reconciled_ns: Optional[int] = None

    def estimated_bytes(self) -> int:
        return 220


@dataclass
class TraceEvent:
    seq: int
    ts_ns: int
    category: str
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    def estimated_bytes(self) -> int:
        return 180 + sum(len(str(k)) + len(str(v)) for k, v in self.details.items())


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str
    observed: Any = None
    expected: Any = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "ok": self.ok,
            "detail": self.detail,
            "observed": self.observed,
            "expected": self.expected,
        }
