import unittest

from io_uring_buffer_ring_validator.buffers import RegisteredBufferPool
from io_uring_buffer_ring_validator.errors import BufferOwnershipError, CapacityExceeded
from io_uring_buffer_ring_validator.models import Limits
from io_uring_buffer_ring_validator.payload import build_payload


class RegisteredBufferPoolTests(unittest.TestCase):
    def make_pool(self, count=4, ring_entries=4, size=64):
        limits = Limits(
            sq_entries=8,
            cq_entries=8,
            buffer_ring_entries=ring_entries,
            buffer_count=count,
            buffer_size=size,
            read_size=32,
        )
        return RegisteredBufferPool(limits), limits

    def test_descriptor_ring_occupancy_matches_free_buffers(self):
        pool, _ = self.make_pool()
        self.assertEqual(pool.descriptor_ring.used, 4)
        leases = [pool.acquire(f"REQ-{index}", f"worker-{index}") for index in range(4)]
        self.assertEqual(pool.descriptor_ring.used, 0)
        self.assertEqual(pool.leased_count(), 4)

        with self.assertRaises(CapacityExceeded):
            pool.acquire("REQ-overflow", "worker")

        pool.release(leases[0].token)
        self.assertEqual(pool.descriptor_ring.used, 1)
        self.assertEqual(pool.leased_count(), 3)

    def test_incarnation_prevents_stale_buffer_write(self):
        pool, _ = self.make_pool(count=1, ring_entries=1)
        first = pool.acquire("REQ-1", "worker")
        first_payload = build_payload(1, "REQ-00000001", 32)
        pool.write_payload(first, first_payload)
        self.assertEqual(pool.snapshot_payload(first, 32)[:4], b"IORB")

        pool.release(first.token)
        second = pool.acquire("REQ-2", "worker")
        self.assertEqual(second.bid, first.bid)
        self.assertGreater(second.incarnation, first.incarnation)

        with self.assertRaises(BufferOwnershipError):
            pool.write_payload(first, b"stale-write" * 4)

        pool.release(second.token)
        pool.force_deregister_all()
        self.assertEqual(pool.leased_count(), 0)
        self.assertTrue(
            all(buffer.state == "deregistered" for buffer in pool.buffers.values())
        )


if __name__ == "__main__":
    unittest.main()
