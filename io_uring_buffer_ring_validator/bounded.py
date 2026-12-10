"""Bounded maps, rings and trace storage with explicit high-water marks."""

from __future__ import annotations

import sys
import time
from collections import OrderedDict, deque
from dataclasses import is_dataclass
from typing import Callable, Generic, Optional, TypeVar

from .errors import CapacityExceeded
from .models import TraceEvent

T = TypeVar("T")


def estimate_bytes(value: object) -> int:
    if isinstance(value, (bytes, bytearray)):
        return len(value) + 64
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 49
    if isinstance(value, dict):
        return sys.getsizeof(value) + sum(
            estimate_bytes(k) + estimate_bytes(v) for k, v in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return sys.getsizeof(value) + sum(estimate_bytes(v) for v in value)
    if is_dataclass(value):
        method = getattr(value, "estimated_bytes", None)
        if callable(method):
            return int(method())
        return sys.getsizeof(value)
    return sys.getsizeof(value)


class BoundedMap(Generic[T]):
    """Ordered map with hard item and optional byte limits."""

    def __init__(
        self,
        name: str,
        max_items: int,
        max_bytes: int = 0,
        estimator: Optional[Callable[[T], int]] = None,
        evict_oldest: bool = False,
    ) -> None:
        if max_items <= 0:
            raise ValueError("max_items must be positive")
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._estimator = estimator or estimate_bytes
        self.evict_oldest = evict_oldest
        self._data: "OrderedDict[str, T]" = OrderedDict()
        self.current_bytes = 0
        self.high_water = 0
        self.rejections = 0
        self.evictions = 0

    def _size(self, value: T) -> int:
        return int(self._estimator(value))

    def add(self, key: str, value: T) -> T:
        size = self._size(value)
        if key in self._data:
            old = self._data[key]
            self.current_bytes -= self._size(old)
            self._data[key] = value
            self.current_bytes += size
            self._data.move_to_end(key)
            return value

        if len(self._data) >= self.max_items:
            if self.evict_oldest:
                old_key, old_value = self._data.popitem(last=False)
                self.current_bytes -= self._size(old_value)
                self.evictions += 1
            else:
                self.rejections += 1
                raise CapacityExceeded(
                    f"{self.name} item limit reached: {len(self._data)}/{self.max_items}"
                )

        if self.max_bytes and self.current_bytes + size > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                f"{self.name} byte limit reached: "
                f"{self.current_bytes + size}/{self.max_bytes}"
            )

        self._data[key] = value
        self.current_bytes += size
        self.high_water = max(self.high_water, len(self._data))
        return value

    def get(self, key: str, default: Optional[T] = None) -> Optional[T]:
        return self._data.get(key, default)

    def pop(self, key: str) -> Optional[T]:
        value = self._data.pop(key, None)
        if value is not None:
            self.current_bytes -= self._size(value)
        return value

    def clear(self) -> None:
        self._data.clear()
        self.current_bytes = 0

    def keys(self):
        return self._data.keys()

    def values(self):
        return list(self._data.values())

    def items(self):
        return list(self._data.items())

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "items": len(self._data),
            "max_items": self.max_items,
            "high_water_mark": self.high_water,
            "estimated_bytes": self.current_bytes,
            "max_bytes": self.max_bytes,
            "rejections": self.rejections,
            "evictions": self.evictions,
        }


class BoundedRing(Generic[T]):
    """Fixed-capacity FIFO ring with count cap and byte accounting."""

    def __init__(self, name: str, capacity: int, max_bytes: int = 0) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.name = name
        self.capacity = capacity
        self.max_bytes = max_bytes
        self._items: deque[T] = deque(maxlen=capacity)
        self.current_bytes = 0
        self.high_water = 0
        self.appended = 0
        self.evicted = 0
        self.rejections = 0

    def append(self, item: T) -> T:
        size = estimate_bytes(item)
        if self.max_bytes and self.current_bytes + size > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(f"{self.name} byte limit reached")
        if len(self._items) == self.capacity:
            old = self._items[0]
            self.current_bytes -= estimate_bytes(old)
            self.evicted += 1
        self._items.append(item)
        self.current_bytes += size
        self.appended += 1
        self.high_water = max(self.high_water, len(self._items))
        return item

    def clear(self) -> None:
        self._items.clear()
        self.current_bytes = 0

    def values(self) -> list[T]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def snapshot(self) -> dict[str, object]:
        return {
            "name": self.name,
            "items": len(self._items),
            "capacity": self.capacity,
            "high_water_mark": self.high_water,
            "estimated_bytes": self.current_bytes,
            "max_bytes": self.max_bytes,
            "appended": self.appended,
            "evicted": self.evicted,
            "rejections": self.rejections,
        }


class TraceLog:
    """Bounded event log; the validator writes it to JSONL at campaign end."""

    def __init__(self, capacity: int = 4096) -> None:
        self.ring = BoundedRing[TraceEvent]("trace_events", capacity)
        self._next_seq = 0

    def event(self, category: str, message: str, **details: object) -> TraceEvent:
        self._next_seq += 1
        event = TraceEvent(
            seq=self._next_seq,
            ts_ns=time.monotonic_ns(),
            category=category,
            message=message,
            details=details,
        )
        self.ring.append(event)
        return event

    def values(self) -> list[TraceEvent]:
        return self.ring.values()

    def __len__(self) -> int:
        return len(self.ring)

    def clear(self) -> None:
        self.ring.clear()
        self._next_seq = 0

    def snapshot(self) -> dict[str, object]:
        return self.ring.snapshot()
