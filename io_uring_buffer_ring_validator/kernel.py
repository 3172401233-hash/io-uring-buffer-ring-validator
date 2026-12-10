"""Deterministic and threaded simulated kernel-side ring behavior."""

from __future__ import annotations

import random
import threading
import time
from typing import Optional

from .models import Completion, CqeKind, Submission
from .payload import build_payload
from .runtime import SafeIoUring


def request_id_from_token(token: str) -> int:
    prefix, _, number = token.rpartition("-")
    if prefix != "REQ":
        raise ValueError(f"not a request token: {token}")
    return int(number)


def complete_read_sqe(
    runtime: SafeIoUring,
    sqe: Submission,
    *,
    payload: Optional[bytes] = None,
    result_code: int = 0,
    cqe_id: Optional[str] = None,
    write_to_buffer: bool = True,
) -> Completion:
    """Complete one READ SQE through the shared CQ ring.

    The caller may hold ``runtime._lock``; the runtime methods are re-entrant.
    """
    token = sqe.request_token or sqe.user_data
    with runtime._lock:
        record = runtime.active_requests.get(token)
        if record is None:
            # The request was fully reaped after an earlier terminal event.
            cqe = Completion(
                cqe_id=cqe_id or f"CQE-LATE-{runtime._cqe_seq + 1:08d}",
                kind=CqeKind.READ,
                user_data=token,
                request_token=token,
                res=result_code,
                created_ns=runtime._now_ns(),
                bid=sqe.bid,
                buffer_incarnation=sqe.buffer_incarnation,
                payload=payload,
            )
            return runtime.publish_completion(cqe)

        if payload is None and result_code == 0:
            payload = build_payload(
                record.request_id, token, record.length, seed=record.request_id
            )

        if result_code == 0 and write_to_buffer and record.lease_token is not None:
            lease = runtime.buffers.active_leases.get(record.lease_token)
            if lease is not None and payload is not None:
                runtime.buffers.write_payload(lease, payload)

        cqe = Completion(
            cqe_id=cqe_id or f"CQE-{runtime._cqe_seq + 1:08d}",
            kind=CqeKind.READ,
            user_data=token,
            request_token=token,
            res=result_code,
            created_ns=runtime._now_ns(),
            bid=record.bid if sqe.bid is None else sqe.bid,
            buffer_incarnation=(
                record.buffer_incarnation
                if sqe.buffer_incarnation is None
                else sqe.buffer_incarnation
            ),
            payload=payload if result_code == 0 else None,
        )
        return runtime.publish_completion(cqe)


def acknowledge_cancel_sqe(
    runtime: SafeIoUring, sqe: Submission, result_code: int = 0
) -> Completion:
    cancel_token = sqe.cancel_token or sqe.user_data
    cqe = Completion(
        cqe_id=f"CQE-CANCEL-{runtime._cqe_seq + 1:08d}",
        kind=CqeKind.CANCEL_ACK,
        user_data=cancel_token,
        cancel_token=cancel_token,
        res=result_code,
        created_ns=runtime._now_ns(),
    )
    return runtime.publish_completion(cqe)


def process_one_sqe(runtime: SafeIoUring, sqe: Submission) -> Optional[Completion]:
    if sqe.opcode == "READ":
        return complete_read_sqe(runtime, sqe)
    if sqe.opcode == "CANCEL":
        return acknowledge_cancel_sqe(runtime, sqe)
    raise ValueError(f"unsupported SQE opcode: {sqe.opcode}")


def drain_submission_queue(runtime: SafeIoUring, max_sqes: Optional[int] = None) -> int:
    processed = 0
    while True:
        sqe = runtime.pop_sqe()
        if sqe is None:
            break
        process_one_sqe(runtime, sqe)
        processed += 1
        if max_sqes is not None and processed >= max_sqes:
            break
    return processed


class ThreadedKernelDriver:
    """Runs a kernel-side SQ consumer and a CQ dispatcher on real threads."""

    def __init__(
        self,
        runtime: SafeIoUring,
        *,
        seed: int = 20261210,
        read_delay_s: tuple[float, float] = (0.0, 0.00008),
        poll_interval_s: float = 0.001,
    ) -> None:
        self.runtime = runtime
        self.seed = seed
        self.read_delay_s = read_delay_s
        self.poll_interval_s = poll_interval_s
        self.stop_event = threading.Event()
        self.kernel_thread: Optional[threading.Thread] = None
        self.completion_thread: Optional[threading.Thread] = None
        self._rng = random.Random(seed)
        self.errors: list[BaseException] = []

    def start(self) -> "ThreadedKernelDriver":
        self.kernel_thread = threading.Thread(
            target=self._kernel_loop, name="io-ring-kernel-model", daemon=True
        )
        self.completion_thread = threading.Thread(
            target=self._completion_loop, name="io-ring-cq-dispatcher", daemon=True
        )
        self.kernel_thread.start()
        self.completion_thread.start()
        return self

    def _kernel_loop(self) -> None:
        try:
            while not self.stop_event.is_set():
                sqe = self.runtime.pop_sqe()
                if sqe is None:
                    self.stop_event.wait(self.poll_interval_s)
                    continue
                if sqe.opcode == "READ" and self.read_delay_s[1] > 0:
                    delay = self._rng.uniform(*self.read_delay_s)
                    if delay:
                        time.sleep(delay)
                process_one_sqe(self.runtime, sqe)
        except BaseException as exc:  # pragma: no cover - surfaced by join test
            self.errors.append(exc)

    def _completion_loop(self) -> None:
        try:
            while not self.stop_event.is_set():
                processed = self.runtime.drain_cq(max_events=64)
                if processed == 0:
                    self.stop_event.wait(self.poll_interval_s)
        except BaseException as exc:  # pragma: no cover - surfaced by join test
            self.errors.append(exc)

    def stop(self, timeout: float = 5.0) -> None:
        self.stop_event.set()
        if self.kernel_thread is not None:
            self.kernel_thread.join(timeout=timeout)
        if self.completion_thread is not None:
            self.completion_thread.join(timeout=timeout)
        self.runtime.drain_cq()
        if self.errors:
            raise RuntimeError(f"kernel driver errors: {self.errors!r}")

    def join(self, timeout: float = 5.0) -> None:
        if self.kernel_thread is not None:
            self.kernel_thread.join(timeout=timeout)
        if self.completion_thread is not None:
            self.completion_thread.join(timeout=timeout)
