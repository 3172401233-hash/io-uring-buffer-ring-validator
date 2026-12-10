"""Monotonic sequence rings with wrap-safe physical slot tags."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, Optional, TypeVar

from .errors import RingEmptyError, RingFullError, InvalidProtocolError
from .bounded import estimate_bytes

T = TypeVar("T")


@dataclass
class Slot(Generic[T]):
    sequence: int
    value: T


class SequenceRing(Generic[T]):
    """A power-of-two circular queue.

    ``head`` and ``tail`` are monotonic logical sequence numbers.  The physical
    slot is ``sequence & mask`` and every slot retains its logical sequence tag.
    A consumer verifies that tag before reading, which prevents a wrap or stale
    slot from being mistaken for a new completion.
    """

    def __init__(self, name: str, capacity: int) -> None:
        if capacity <= 0 or capacity & (capacity - 1):
            raise ValueError(f"{name} capacity must be a positive power of two")
        self.name = name
        self.capacity = capacity
        self.mask = capacity - 1
        self._slots: list[Optional[Slot[T]]] = [None] * capacity
        self.head = 0
        self.tail = 0
        self.total_pushed = 0
        self.total_popped = 0
        self.high_water = 0
        self.wrap_count = 0

    @property
    def used(self) -> int:
        return self.tail - self.head

    @property
    def free(self) -> int:
        return self.capacity - self.used

    def push(self, value: T) -> int:
        if self.used >= self.capacity:
            raise RingFullError(
                f"{self.name} ring full: used={self.used} capacity={self.capacity}"
            )
        sequence = self.tail
        physical = sequence & self.mask
        if self._slots[physical] is not None:
            raise InvalidProtocolError(
                f"{self.name} physical slot {physical} still occupied at seq {sequence}"
            )
        self._slots[physical] = Slot(sequence=sequence, value=value)
        self.tail = sequence + 1
        self.total_pushed += 1
        self.high_water = max(self.high_water, self.used)
        self.wrap_count = self.tail // self.capacity
        return sequence

    def pop(self) -> tuple[T, int]:
        if self.head >= self.tail:
            raise RingEmptyError(f"{self.name} ring empty")
        sequence = self.head
        physical = sequence & self.mask
        slot = self._slots[physical]
        if slot is None:
            raise InvalidProtocolError(
                f"{self.name} missing slot at physical {physical}, sequence {sequence}"
            )
        if slot.sequence != sequence:
            raise InvalidProtocolError(
                f"{self.name} stale slot tag: expected {sequence}, got {slot.sequence}"
            )
        value = slot.value
        self._slots[physical] = None
        self.head = sequence + 1
        self.total_popped += 1
        return value, sequence

    def peek_head(self) -> Optional[T]:
        if self.head >= self.tail:
            return None
        slot = self._slots[self.head & self.mask]
        return slot.value if slot is not None else None

    def estimated_bytes(self) -> int:
        return (
            self.capacity * 8
            + sum(estimate_bytes(slot.value) for slot in self._slots if slot is not None)
        )

    def clear(self, reset_indices: bool = True) -> None:
        self._slots = [None] * self.capacity
        if reset_indices:
            self.head = 0
            self.tail = 0
            self.total_pushed = 0
            self.total_popped = 0
            self.high_water = 0
            self.wrap_count = 0

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "capacity": self.capacity,
            "used": self.used,
            "free": self.free,
            "head": self.head,
            "tail": self.tail,
            "high_water_mark": self.high_water,
            "wrap_count": self.wrap_count,
            "total_pushed": self.total_pushed,
            "total_popped": self.total_popped,
            "occupied_physical_slots": sum(slot is not None for slot in self._slots),
            "estimated_bytes": self.estimated_bytes(),
        }
