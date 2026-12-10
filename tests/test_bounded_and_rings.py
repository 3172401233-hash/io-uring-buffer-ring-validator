import unittest

from io_uring_buffer_ring_validator.bounded import BoundedMap, BoundedRing
from io_uring_buffer_ring_validator.errors import RingFullError
from io_uring_buffer_ring_validator.payload import build_payload, parse_payload
from io_uring_buffer_ring_validator.rings import SequenceRing


class SequenceRingTests(unittest.TestCase):
    def test_wrap_uses_monotonic_sequences_and_slot_tags(self):
        ring = SequenceRing("test", 4)
        for value in range(4):
            self.assertEqual(ring.push(value), value)

        self.assertEqual(ring.used, 4)
        with self.assertRaises(RingFullError):
            ring.push(5)

        popped = [ring.pop()[0] for _ in range(4)]
        self.assertEqual(popped, [0, 1, 2, 3])
        self.assertEqual(ring.head, 4)

        sequence = ring.push(40)
        self.assertEqual(sequence, 4)
        value, popped_sequence = ring.pop()
        self.assertEqual((value, popped_sequence), (40, 4))
        self.assertGreaterEqual(ring.wrap_count, 1)

    def test_snapshot_reports_real_occupancy(self):
        ring = SequenceRing("test", 2)
        ring.push("a")
        snapshot = ring.snapshot()
        self.assertEqual(snapshot["used"], 1)
        self.assertEqual(snapshot["occupied_physical_slots"], 1)
        ring.pop()
        self.assertEqual(ring.snapshot()["occupied_physical_slots"], 0)


class BoundedContainerTests(unittest.TestCase):
    def test_bounded_map_hard_limit(self):
        registry = BoundedMap("items", 2)
        registry.add("a", 1)
        registry.add("b", 2)
        with self.assertRaises(Exception):
            registry.add("c", 3)
        self.assertEqual(len(registry), 2)
        self.assertEqual(registry.rejections, 1)

    def test_bounded_map_evicts_oldest_when_configured(self):
        registry = BoundedMap("items", 2, evict_oldest=True)
        registry.add("a", 1)
        registry.add("b", 2)
        registry.add("c", 3)
        self.assertEqual(set(registry.keys()), {"b", "c"})
        self.assertEqual(registry.evictions, 1)

    def test_bounded_ring_has_fixed_capacity(self):
        ring = BoundedRing("events", 3)
        for index in range(5):
            ring.append(index)
        self.assertEqual(len(ring), 3)
        self.assertEqual(ring.high_water, 3)
        self.assertEqual(ring.values(), [2, 3, 4])


class PayloadEnvelopeTests(unittest.TestCase):
    def test_payload_round_trip_contains_request_token(self):
        payload = build_payload(42, "REQ-00000042", 64)
        header = parse_payload(payload)
        self.assertEqual(header.request_id, 42)
        self.assertEqual(header.token_tag, b"REQ-00000042")

    def test_invalid_payload_is_rejected(self):
        with self.assertRaises(ValueError):
            parse_payload(b"not-an-identity-envelope")


if __name__ == "__main__":
    unittest.main()
