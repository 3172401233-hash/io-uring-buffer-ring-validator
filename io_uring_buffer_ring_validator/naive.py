"""Intentionally unsafe legacy io_uring/buffer-ring implementation.

This module is the negative control.  It reproduces the failure mode in the
task statement: cancellation recycles a numeric buffer id before the late CQE
is drained, completion data is read through the reused bid without an
incarnation/token lease, and the CQ index can advance without publishing a
fresh CQE.  It is never used by the safe runtime or acceptance gates except to
prove that the validator detects these defects.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .payload import build_payload, parse_payload


@dataclass
class NaiveRequest:
    request_id: int
    token: str
    bid: int
    worker_id: str
    length: int
    canceled: bool = False
    terminal_count: int = 0
    delivered_data: list[bytes] = field(default_factory=list)
    completion_codes: list[str] = field(default_factory=list)


class NaiveCompletionRing:
    """A buggy ring that advances indices and leaves stale physical slots."""

    def __init__(self, capacity: int = 2) -> None:
        if capacity & (capacity - 1):
            raise ValueError("capacity must be power of two")
        self.capacity = capacity
        self.mask = capacity - 1
        self.slots: list[Optional[dict[str, Any]]] = [None] * capacity
        self.head = 0
        self.tail = 0
        self.index_only_advances = 0
        self.empty_slot_reads = 0

    def publish(self, cqe: dict[str, Any]) -> int:
        sequence = self.tail
        physical = sequence & self.mask
        self.slots[physical] = cqe
        self.tail = sequence + 1
        return sequence

    def publish_index_only(self) -> int:
        sequence = self.tail
        self.tail = sequence + 1
        self.index_only_advances += 1
        return sequence

    def poll(self) -> Optional[dict[str, Any]]:
        if self.head >= self.tail:
            return None
        sequence = self.head
        physical = sequence & self.mask
        cqe = self.slots[physical]
        self.head = sequence + 1
        if cqe is None:
            self.empty_slot_reads += 1
        # Deliberately do not clear the physical slot: a wrapped stale CQE can
        # be read again after an index-only publication.
        return cqe


class NaiveIoUring:
    def __init__(self, buffer_count: int = 4, buffer_size: int = 128) -> None:
        self.buffer_count = buffer_count
        self.buffer_size = buffer_size
        self.buffers = [bytearray(buffer_size) for _ in range(buffer_count)]
        self.owner_by_bid: dict[int, int] = {}
        self.requests: dict[int, NaiveRequest] = {}
        self.cq = NaiveCompletionRing(capacity=2)
        self.violations: list[dict[str, str]] = []
        self.events: list[dict[str, Any]] = []

    def _record(self, code: str, detail: str, **observed: Any) -> None:
        item = {"code": code, "detail": detail, "observed": observed}
        self.violations.append(item)
        self.events.append({"code": code, **observed})

    def submit_read(
        self,
        request_id: int,
        bid: int,
        worker_id: str = "naive-worker",
        length: int = 64,
    ) -> NaiveRequest:
        token = f"REQ-{request_id:08d}"
        request = NaiveRequest(
            request_id=request_id,
            token=token,
            bid=bid,
            worker_id=worker_id,
            length=length,
        )
        self.requests[request_id] = request
        self.owner_by_bid[bid] = request_id
        return request

    def write_kernel_data(self, request_id: int, payload: bytes) -> None:
        request = self.requests[request_id]
        buffer = self.buffers[request.bid]
        buffer[: len(payload)] = payload[: self.buffer_size]

    def cancel(self, request_id: int, reason: str = "naive_cancel") -> None:
        request = self.requests[request_id]
        request.canceled = True
        # Root bug #1: numeric bid is recycled immediately without waiting for
        # the late target CQE or any incarnation/lease reconciliation.
        current_owner = self.owner_by_bid.pop(request.bid, None)
        self._record(
            "BUFFER_REUSED_BEFORE_LATE_COMPLETION",
            "cancellation recycled bid before the late CQE was drained",
            request_id=request_id,
            bid=request.bid,
            previous_owner=current_owner,
            reason=reason,
        )

    def publish_completion(self, request_id: int) -> dict[str, Any]:
        request = self.requests[request_id]
        cqe = {
            "user_data": request.token,
            "request_id": request_id,
            "bid": request.bid,
            "res": request.length,
            "cqe_kind": "read",
        }
        sequence = self.cq.publish(cqe)
        return {"cqe": cqe, "sequence": sequence}

    def publish_index_only(self, request_id: int) -> int:
        return self.cq.publish_index_only()

    def poll_completion(self) -> Optional[NaiveRequest]:
        cqe = self.cq.poll()
        if cqe is None:
            return None
        if cqe.get("cqe_kind") != "read":
            return None
        request_id = int(cqe["request_id"])
        request = self.requests[request_id]
        bid = int(cqe["bid"])
        # Root bug #2: the caller is selected by user_data, but data is copied
        # through the reusable numeric bid with no incarnation check.
        data = bytes(self.buffers[bid][: request.length])
        request.delivered_data.append(data)
        request.terminal_count += 1
        request.completion_codes.append("DELIVERED_THROUGH_REUSED_BID")

        if request.canceled:
            self._record(
                "CANCELLED_LATE_RESULT_DELIVERED",
                "a cancelled request received business data from a late CQE",
                request_id=request_id,
                bid=bid,
                terminal_count=request.terminal_count,
            )

        try:
            header = parse_payload(data)
            if header.request_id != request.request_id:
                self._record(
                    "CROSS_REQUEST_PAYLOAD_MISMATCH",
                    "request received payload identity belonging to another request",
                    caller_request_id=request.request_id,
                    payload_request_id=header.request_id,
                    bid=bid,
                )
        except ValueError:
            pass

        owner = self.owner_by_bid.get(bid)
        if owner is not None and owner != request.request_id:
            self._record(
                "CQE_MISMATCH_BY_REUSED_BID",
                "CQE bid resolves to a newer buffer owner",
                cqe_request_id=request.request_id,
                current_owner_request_id=owner,
                bid=bid,
            )
        return request


def run_naive_control() -> dict[str, Any]:
    """Run the fixed unsafe timeline and return its pathology report."""
    ring = NaiveIoUring(buffer_count=4, buffer_size=128)
    payload_1 = build_payload(1, "REQ-00000001", 64, seed=1)
    payload_2 = build_payload(2, "REQ-00000002", 64, seed=2)
    payload_4 = build_payload(4, "REQ-00000004", 64, seed=4)

    # R1 owns numeric bid 0 and its first read writes identity P1.
    ring.submit_read(1, bid=0, worker_id="worker-a")
    ring.write_kernel_data(1, payload_1)

    # Cancellation happens; the naive layer immediately recycles bid 0.
    ring.cancel(1, reason="worker_cancel")

    # R2 is assigned the same numeric bid and its read overwrites the buffer.
    ring.submit_read(2, bid=0, worker_id="worker-b")
    ring.write_kernel_data(2, payload_2)

    # R1's late CQE is polled after the buffer has been overwritten by R2.
    ring.publish_completion(1)
    first_poll = ring.poll_completion()

    # R2's own completion is then processed.
    ring.publish_completion(2)
    ring.poll_completion()

    # R3's CQ index advances but no CQE is actually published.  With a
    # capacity-two ring and no slot clearing, the consumer wraps to the stale
    # R1 slot and processes R1 a second time.
    ring.submit_read(3, bid=1, worker_id="worker-c")
    ring.publish_index_only(3)
    stale_poll = ring.poll_completion()
    ring._record(
        "RING_INDEX_ADVANCED_WITHOUT_CQE",
        "CQ tail advanced for R3 but no completion entry was written",
        missing_request_id=3,
        index_only_advances=ring.cq.index_only_advances,
    )
    if stale_poll is not None and stale_poll.request_id == 1:
        ring._record(
            "STALE_WRAPPED_CQE_DUPLICATE",
            "wrap read returned a stale physical CQE and re-terminated R1",
            request_id=1,
            terminal_count=ring.requests[1].terminal_count,
        )

    # A later healthy request proves the ring continued moving while R3 was
    # lost.
    ring.submit_read(4, bid=1, worker_id="worker-d")
    ring.write_kernel_data(4, payload_4)
    ring.publish_completion(4)
    ring.poll_completion()

    r1 = ring.requests[1]
    r3 = ring.requests[3]
    r1_actual_payload_id: Optional[int] = None
    if r1.delivered_data:
        try:
            r1_actual_payload_id = parse_payload(r1.delivered_data[0]).request_id
        except ValueError:
            r1_actual_payload_id = None

    pathology_counts: dict[str, int] = {}
    for violation in ring.violations:
        code = violation["code"]
        pathology_counts[code] = pathology_counts.get(code, 0) + 1

    required = {
        "BUFFER_REUSED_BEFORE_LATE_COMPLETION",
        "CANCELLED_LATE_RESULT_DELIVERED",
        "CROSS_REQUEST_PAYLOAD_MISMATCH",
        "CQE_MISMATCH_BY_REUSED_BID",
        "RING_INDEX_ADVANCED_WITHOUT_CQE",
        "STALE_WRAPPED_CQE_DUPLICATE",
    }
    reproduced = required.issubset(pathology_counts.keys())
    lost_terminal = r3.terminal_count == 0
    exactly_once_violation = r1.terminal_count != 1
    control_ok = reproduced and lost_terminal and exactly_once_violation

    return {
        "ok": control_ok,
        "control_reproduction_ok": control_ok,
        "required_pathologies": sorted(required),
        "pathology_counts": pathology_counts,
        "violations": ring.violations,
        "requests": [
            {
                "request_id": request.request_id,
                "token": request.token,
                "bid": request.bid,
                "canceled": request.canceled,
                "terminal_count": request.terminal_count,
                "delivered_payload_count": len(request.delivered_data),
                "delivered_payload_request_ids": [
                    _safe_payload_id(data) for data in request.delivered_data
                ],
            }
            for request in sorted(ring.requests.values(), key=lambda item: item.request_id)
        ],
        "key_evidence": {
            "r1_caller_expected_payload_request_id": 1,
            "r1_caller_actual_payload_request_id": r1_actual_payload_id,
            "r1_terminal_count": r1.terminal_count,
            "r3_terminal_count": r3.terminal_count,
            "cq_index_only_advances": ring.cq.index_only_advances,
            "cq_empty_slot_reads": ring.cq.empty_slot_reads,
        },
        "interpretation": (
            "The naive plane recycles bid 0 on cancellation, lets R2 overwrite "
            "the buffer, delivers R2 identity bytes to cancelled R1, and loses "
            "R3 while advancing CQ indices; wrap then replays stale R1."
        ),
    }


def _safe_payload_id(data: bytes) -> Optional[int]:
    try:
        return parse_payload(data).request_id
    except ValueError:
        return None
