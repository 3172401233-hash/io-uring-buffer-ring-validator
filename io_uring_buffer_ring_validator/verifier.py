"""Independent invariant checks over a safe runtime and campaign outcomes."""

from __future__ import annotations

from typing import Any, Optional, Sequence

from .models import CheckResult, RequestStatus
from .payload import parse_payload
from .runtime import SafeIoUring


def check(
    name: str,
    ok: bool,
    detail: str,
    observed: Any = None,
    expected: Any = None,
) -> CheckResult:
    return CheckResult(
        name=name, ok=bool(ok), detail=detail, observed=observed, expected=expected
    )


def _map_capacity_checks(snapshot: dict[str, Any]) -> list[CheckResult]:
    checks: list[CheckResult] = []
    capacity_fields = [
        ("submission_ring", "capacity", "high_water_mark"),
        ("completion_ring", "capacity", "high_water_mark"),
        ("buffer_ring", "capacity", "high_water_mark"),
        ("workers", "max_items", "high_water_mark"),
        ("active_requests", "max_items", "high_water_mark"),
        ("pending_cancellations", "max_items", "high_water_mark"),
        ("terminal_requests", "max_items", "high_water_mark"),
        ("cancellation_audit", "capacity", "high_water_mark"),
        ("orphan_completions", "capacity", "high_water_mark"),
        ("protocol_violations", "capacity", "high_water_mark"),
        ("trace", "capacity", "high_water_mark"),
    ]
    for section, limit_key, hwm_key in capacity_fields:
        section_data = snapshot[section]
        limit = section_data[limit_key]
        hwm = section_data[hwm_key]
        current_items = section_data.get("items", section_data.get("used", 0))
        checks.append(
            check(
                f"capacity:{section}",
                hwm <= limit and current_items <= limit,
                f"{section} HWM={hwm}, current={current_items}, limit={limit}",
                observed={"hwm": hwm, "current": current_items},
                expected={"limit": limit},
            )
        )
    total = snapshot["estimated_total_bytes"]
    limit = snapshot["memory_limit_bytes"]
    checks.append(
        check(
            "memory:total_bytes_hard_limit",
            total <= limit,
            f"estimated total memory {total} bytes <= {limit}",
            observed=total,
            expected=f"<= {limit}",
        )
    )
    return checks


def verify_runtime(
    runtime: SafeIoUring,
    *,
    expected_successes: Optional[int] = None,
    expected_cancellations: Optional[int] = None,
    require_idle: bool = True,
) -> list[CheckResult]:
    snapshot = runtime.resource_snapshot()
    checks: list[CheckResult] = []
    checks.extend(_map_capacity_checks(snapshot))

    violations = list(runtime.protocol_violations.values())
    checks.append(
        check(
            "protocol:no_violations",
            not violations,
            "safe runtime recorded no identity or protocol violations",
            observed=[item.get("code") for item in violations],
            expected=[],
        )
    )

    counters = snapshot["counters"]
    checks.append(
        check(
            "ring:cqe_published_equals_processed",
            counters["cqe_published"] == counters["cqe_processed"],
            "every published CQE was popped and dispatched exactly once",
            observed={
                "published": counters["cqe_published"],
                "processed": counters["cqe_processed"],
            },
            expected="equal",
        )
    )
    checks.append(
        check(
            "ring:no_orphan_or_mismatch",
            counters["orphan_cqe"] == 0
            and counters["buffer_mismatch"] == 0
            and counters["payload_mismatch"] == 0,
            "no orphan CQE, buffer mismatch or payload identity mismatch",
            observed={
                "orphan": counters["orphan_cqe"],
                "buffer_mismatch": counters["buffer_mismatch"],
                "payload_mismatch": counters["payload_mismatch"],
            },
            expected={"orphan": 0, "buffer_mismatch": 0, "payload_mismatch": 0},
        )
    )

    if require_idle:
        checks.append(
            check(
                "lifecycle:runtime_idle_before_close",
                len(runtime.active_requests) == 0
                and runtime.sq.used == 0
                and runtime.cq.used == 0
                and runtime.buffers.leased_count() == 0
                and len(runtime.cancellations) == 0,
                "all request associations, rings and cancellation records settled",
                observed={
                    "active_requests": len(runtime.active_requests),
                    "sq_used": runtime.sq.used,
                    "cq_used": runtime.cq.used,
                    "leased_buffers": runtime.buffers.leased_count(),
                    "pending_cancellations": len(runtime.cancellations),
                },
                expected={"all": 0},
            )
        )

    records = runtime.terminal_requests.values()
    terminal_tokens: list[str] = []
    terminal_counts: dict[str, int] = {}
    success_count = 0
    cancellation_count = 0
    failed_count = 0
    for record in records:
        terminal_tokens.append(record.token)
        terminal_counts[record.token] = terminal_counts.get(record.token, 0) + 1
        if record.terminal_state not in RequestStatus.TERMINAL:
            checks.append(
                check(
                    f"terminal:{record.token}",
                    False,
                    f"record has non-terminal state {record.terminal_state}",
                    observed=record.terminal_state,
                    expected=list(RequestStatus.TERMINAL),
                )
            )
            continue
        if record.result is None or not record.event.is_set():
            checks.append(
                check(
                    f"terminal:{record.token}",
                    False,
                    "terminal record lacks result or event",
                )
            )
            continue
        if record.terminal_state == RequestStatus.COMPLETED:
            success_count += 1
            result = record.result
            if result is None or not result.ok or result.data is None:
                checks.append(
                    check(
                        f"payload:{record.token}",
                        False,
                        "completed request lacks validated business data",
                    )
                )
                continue
            try:
                header = parse_payload(result.data)
                payload_ok = (
                    header.request_id == record.request_id
                    and header.token_tag == record.token.encode()[:64]
                    and result.bid == record.bid
                    and result.buffer_incarnation == record.buffer_incarnation
                )
            except ValueError as exc:
                payload_ok = False
                header = None
                payload_error = str(exc)
            else:
                payload_error = ""
            checks.append(
                check(
                    f"payload_identity:{record.token}",
                    payload_ok,
                    "delivered payload and CQE buffer identity match this request",
                    observed={
                        "request_id": record.request_id,
                        "payload_request_id": getattr(header, "request_id", None),
                        "bid": result.bid,
                        "record_bid": record.bid,
                        "incarnation": result.buffer_incarnation,
                        "record_incarnation": record.buffer_incarnation,
                        "error": payload_error,
                    },
                    expected="request token/request id/bid/incarnation all match",
                )
            )
        elif record.terminal_state == RequestStatus.FAILED:
            failed_count += 1
            checks.append(
                check(
                    f"failed_request:{record.token}",
                    False,
                    "a request reached FAILED instead of success or cancellation",
                    observed=record.result.reason if record.result is not None else None,
                    expected="completed or cancelled",
                )
            )
        elif record.terminal_state in RequestStatus.NON_DELIVERING_TERMINAL:
            cancellation_count += 1
            no_data = (
                record.result is not None
                and record.result.data is None
                and not record.data_delivered
            )
            checks.append(
                check(
                    f"cancelled_no_business_data:{record.token}",
                    no_data,
                    "cancelled/exit-cancelled request delivered no business payload",
                    observed={
                        "terminal": record.terminal_state,
                        "data_delivered": record.data_delivered,
                        "result_data": None if record.result is None else record.result.data,
                        "late_payloads_discarded": record.late_payload_discarded,
                    },
                    expected={"data": None, "data_delivered": False},
                )
            )

    duplicate_terminal = {
        token: count for token, count in terminal_counts.items() if count != 1
    }
    checks.append(
        check(
            "terminal:exactly_one_record_per_token",
            not duplicate_terminal,
            "each request token has exactly one retained terminal record",
            observed=duplicate_terminal,
            expected={},
        )
    )
    if expected_successes is not None:
        checks.append(
            check(
                "count:successful_requests",
                success_count == expected_successes,
                f"successful terminal count {success_count} == {expected_successes}",
                observed=success_count,
                expected=expected_successes,
            )
        )
    if expected_cancellations is not None:
        checks.append(
            check(
                "count:cancelled_requests",
                cancellation_count == expected_cancellations,
                f"cancellation terminal count {cancellation_count} == {expected_cancellations}",
                observed=cancellation_count,
                expected=expected_cancellations,
            )
        )
    checks.append(
        check(
            "terminal:no_failed_requests",
            failed_count == 0,
            "no request ended in a protocol or kernel failure",
            observed=failed_count,
            expected=0,
        )
    )

    checks.append(
        check(
            "buffer:lease_balance",
            runtime.buffers.lease_count == runtime.buffers.release_count
            and runtime.buffers.leased_count() == 0,
            "every acquired buffer lease was released exactly once",
            observed={
                "acquisitions": runtime.buffers.lease_count,
                "releases": runtime.buffers.release_count,
                "active": runtime.buffers.leased_count(),
            },
            expected={"acquisitions": runtime.buffers.lease_count, "active": 0},
        )
    )
    return checks


def verify_shutdown(report: dict[str, Any]) -> list[CheckResult]:
    return [
        check(
            "shutdown:no_occupied_ring_slots",
            report.get("remaining_ring_slots") == 0
            and report["submission_ring"]["occupied_physical_slots"] == 0
            and report["completion_ring"]["occupied_physical_slots"] == 0
            and report["buffer_ring"]["occupied_physical_slots"] == 0,
            "process/validator exit leaves no occupied SQ/CQ/buffer-ring slots",
            observed=report.get("remaining_ring_slots"),
            expected=0,
        ),
        check(
            "shutdown:no_leased_buffers",
            report.get("remaining_leased_buffers") == 0
            and report["registered_buffers"]["active_leases"] == 0,
            "all registered buffer leases are released or deregistered at exit",
            observed=report["registered_buffers"]["active_leases"],
            expected=0,
        ),
        check(
            "shutdown:all_buffers_deregistered",
            report["registered_buffers"]["buffer_states"].get("deregistered")
            == report["limits"]["buffer_count"],
            "all registered buffer state is torn down",
            observed=report["registered_buffers"]["buffer_states"],
            expected={"deregistered": report["limits"]["buffer_count"]},
        ),
    ]


def all_passed(checks: Sequence[CheckResult]) -> bool:
    return all(check_result.ok for check_result in checks)


def checks_to_dicts(checks: Sequence[CheckResult]) -> list[dict[str, Any]]:
    return [item.to_dict() for item in checks]
