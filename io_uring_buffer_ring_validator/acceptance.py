"""Machine-readable acceptance campaign and gate aggregation."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .benchmark import evaluate_slo, quick_slo
from .naive import run_naive_control
from .scenario import (
    run_canonical_campaign,
    run_memory_pressure,
    run_ring_wrap_campaign,
    run_thread_stress,
)

DEFAULT_REPORT = Path("artifacts/io-uring-buffer-ring-report.json")
DEFAULT_SUMMARY = Path("artifacts/acceptance-summary.json")
DEFAULT_TRACE = Path("artifacts/trace.jsonl")


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )


def run_acceptance(
    *,
    output_path: str | Path = DEFAULT_REPORT,
    summary_path: str | Path = DEFAULT_SUMMARY,
    trace_path: str | Path = DEFAULT_TRACE,
    quick: bool = False,
) -> dict[str, Any]:
    started = time.perf_counter()
    canonical = run_canonical_campaign(trace_path=trace_path)
    ring_wrap = run_ring_wrap_campaign()
    thread_stress = run_thread_stress(quick=quick)
    memory_pressure = run_memory_pressure()
    naive_control = run_naive_control()
    slo = quick_slo() if quick else evaluate_slo()
    elapsed = time.perf_counter() - started

    gates = {
        "canonical_exactly_once_and_buffer_binding": bool(canonical["ok"]),
        "ring_wrap_matrix": bool(ring_wrap["ok"]),
        "real_thread_contention": bool(thread_stress["ok"]),
        "memory_hard_bounds": bool(memory_pressure["ok"]),
        "naive_failure_control_reproduced": bool(
            naive_control["control_reproduction_ok"]
        ),
        "throughput_at_least_75_percent": bool(
            slo["gates"]["throughput_at_least_75_percent"]
        ),
        "p99_increase_at_most_15_percent": bool(
            slo["gates"]["p99_increase_at_most_15_percent"]
        ),
        "clean_exit_no_occupied_ring_slots": bool(
            canonical["shutdown"]["remaining_ring_slots"] == 0
            and thread_stress["shutdown_remaining_slots"] == 0
        ),
    }
    report = {
        "schema": "io-uring-buffer-ring-validator/1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(elapsed, 3),
        "quick": quick,
        "ok": all(gates.values()),
        "gates": gates,
        "key_metrics": {
            "canonical_checks": len(canonical["checks"]),
            "canonical_trace_events": canonical["trace_events"],
            "ring_wrap_profiles": len(ring_wrap["profiles"]),
            "thread_stress_operations": thread_stress["total_operations"],
            "thread_stress_completed": thread_stress["completed_outcomes"],
            "thread_stress_cancelled": thread_stress["cancelled_outcomes"],
            "naive_pathology_codes": sorted(naive_control["pathology_counts"]),
            "throughput_ratio": slo["ratios"]["throughput_safe_over_baseline"],
            "p99_ratio": slo["ratios"]["p99_safe_over_baseline"],
            "canonical_memory_bytes": canonical["resource_before_close"][
                "estimated_total_bytes"
            ],
            "thread_stress_memory_bytes": thread_stress["resource_high_water"][
                "estimated_total_bytes"
            ],
        },
        "canonical": canonical,
        "ring_wrap": ring_wrap,
        "thread_stress": thread_stress,
        "memory_pressure": memory_pressure,
        "naive_control": naive_control,
        "performance": slo,
    }

    output = Path(output_path)
    summary = Path(summary_path)
    _write_json(output, report)
    summary_payload = {
        "ok": report["ok"],
        "generated_at_utc": report["generated_at_utc"],
        "elapsed_seconds": report["elapsed_seconds"],
        "gates": gates,
        "key_metrics": report["key_metrics"],
        "report_path": str(output),
        "trace_path": str(trace_path),
    }
    _write_json(summary, summary_payload)
    return report
