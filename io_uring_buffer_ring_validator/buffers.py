"""Registered buffer ring and incarnation-safe buffer leases."""

from __future__ import annotations

import time
from typing import Optional

from .errors import BufferOwnershipError, CapacityExceeded
from .models import (
    BufferDescriptor,
    BufferLease,
    BufferStatus,
    Limits,
    RegisteredBuffer,
)
from .rings import SequenceRing


class RegisteredBufferPool:
    """Owns fixed registered buffers and the ring of available descriptors.

    A free buffer always has exactly one descriptor in ``descriptor_ring``.
    Acquiring a descriptor removes it and binds a unique lease token plus a
    monotonic buffer incarnation.  Releasing pushes the descriptor back only
    after every completion associated with that lease has been reconciled.
    """

    def __init__(self, limits: Limits) -> None:
        limits.validate()
        self.limits = limits
        self.descriptor_ring = SequenceRing[BufferDescriptor](
            "registered_buffer_ring", limits.buffer_ring_entries
        )
        self.buffers: dict[int, RegisteredBuffer] = {}
        self.active_leases: dict[str, BufferLease] = {}
        self.high_water_leased = 0
        self.lease_count = 0
        self.release_count = 0
        for bid in range(limits.buffer_count):
            buffer = RegisteredBuffer(
                bid=bid,
                capacity=limits.buffer_size,
                payload=bytearray(limits.buffer_size),
            )
            self.buffers[bid] = buffer
            descriptor = BufferDescriptor(
                bid=bid,
                length=limits.buffer_size,
                address=0x10000 + bid * limits.buffer_size,
                registered_generation=1,
            )
            self.descriptor_ring.push(descriptor)

    def acquire(self, request_token: str, worker_id: str) -> BufferLease:
        if self.descriptor_ring.used == 0:
            raise CapacityExceeded(
                "no free registered buffer descriptor; all buffers are leased/draining"
            )
        descriptor, _ring_seq = self.descriptor_ring.pop()
        buffer = self.buffers[descriptor.bid]
        if buffer.state != BufferStatus.FREE or buffer.lease_token is not None:
            raise BufferOwnershipError(
                f"bid {buffer.bid} was selected while state={buffer.state}"
            )
        buffer.incarnation += 1
        lease = BufferLease(
            token=f"BUF-{buffer.bid:04d}-INC-{buffer.incarnation:08d}",
            bid=buffer.bid,
            incarnation=buffer.incarnation,
            request_token=request_token,
            worker_id=worker_id,
            acquired_ns=time.monotonic_ns(),
            length=self.limits.read_size,
        )
        buffer.state = BufferStatus.LEASED
        buffer.lease_token = lease.token
        self.active_leases[lease.token] = lease
        self.lease_count += 1
        self.high_water_leased = max(self.high_water_leased, len(self.active_leases))
        return lease

    def mark_draining(self, lease_token: Optional[str]) -> None:
        if lease_token is None:
            return
        lease = self.active_leases.get(lease_token)
        if lease is None:
            return
        buffer = self.buffers[lease.bid]
        if buffer.lease_token != lease_token:
            raise BufferOwnershipError(f"lease token mismatch for bid {lease.bid}")
        if buffer.state == BufferStatus.LEASED:
            buffer.state = BufferStatus.DRAINING

    def write_payload(self, lease: BufferLease, data: bytes) -> bytes:
        buffer = self.buffers[lease.bid]
        if buffer.lease_token != lease.token or buffer.incarnation != lease.incarnation:
            raise BufferOwnershipError("cannot write through a stale buffer incarnation")
        if len(data) > buffer.capacity:
            raise ValueError("payload larger than registered buffer")
        buffer.payload[: len(data)] = data
        if len(data) < buffer.capacity:
            buffer.payload[len(data) :] = b"\x00" * (buffer.capacity - len(data))
        return bytes(buffer.payload[: lease.length if lease.length <= len(data) else len(data)])

    def snapshot_payload(self, lease: BufferLease, length: int) -> bytes:
        buffer = self.buffers[lease.bid]
        if buffer.lease_token != lease.token or buffer.incarnation != lease.incarnation:
            raise BufferOwnershipError("cannot snapshot a stale buffer incarnation")
        return bytes(buffer.payload[: min(length, buffer.capacity)])

    def release(self, lease_token: Optional[str]) -> None:
        if lease_token is None:
            return
        lease = self.active_leases.pop(lease_token, None)
        if lease is None:
            return
        buffer = self.buffers[lease.bid]
        if buffer.lease_token != lease_token or buffer.incarnation != lease.incarnation:
            raise BufferOwnershipError(
                f"release mismatch: bid={lease.bid} token={lease_token}"
            )
        buffer.state = BufferStatus.FREE
        buffer.lease_token = None
        descriptor = BufferDescriptor(
            bid=lease.bid,
            length=self.limits.buffer_size,
            address=0x10000 + lease.bid * self.limits.buffer_size,
            registered_generation=buffer.incarnation,
        )
        try:
            self.descriptor_ring.push(descriptor)
        except Exception:
            buffer.state = BufferStatus.LEASED
            buffer.lease_token = lease_token
            self.active_leases[lease_token] = lease
            raise
        self.release_count += 1

    def force_deregister_all(self) -> None:
        self.descriptor_ring.clear()
        self.active_leases.clear()
        for buffer in self.buffers.values():
            buffer.state = BufferStatus.DEREGISTERED
            buffer.lease_token = None
            buffer.payload = bytearray(buffer.capacity)

    def leased_count(self) -> int:
        return len(self.active_leases)

    def snapshot(self) -> dict[str, object]:
        states: dict[str, int] = {}
        for buffer in self.buffers.values():
            states[buffer.state] = states.get(buffer.state, 0) + 1
        payload_bytes = self.limits.buffer_count * self.limits.buffer_size
        state_bytes = sum(buffer.estimated_bytes() for buffer in self.buffers.values())
        return {
            "registered_buffers": len(self.buffers),
            "max_registered_buffers": self.limits.buffer_count,
            "payload_bytes": payload_bytes,
            "state_estimated_bytes": state_bytes,
            "total_estimated_bytes": payload_bytes + state_bytes,
            "active_leases": len(self.active_leases),
            "high_water_leases": self.high_water_leased,
            "lease_acquisitions": self.lease_count,
            "lease_releases": self.release_count,
            "buffer_states": states,
            "descriptor_ring": self.descriptor_ring.snapshot(),
        }
