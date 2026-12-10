"""Paired deterministic throughput/P99 model for the safety overhead gate."""

from __future__ import annotations

import random
from dataclasses import asdict, dataclass
from typing import Any

from .metrics import percentile


@dataclass(frozen=True)
class BenchmarkConfig:
    operations: int = 4096
    workers: int = 8
    base_service_us: float = 120.0
    jitter_us: float = 18.0
    safety_validation_us: float = 4.0
    lock_contention_us: float = 2.0
    cancel_fraction: float = 0.02
    cancel_reconcile_us: float = 12.0
    offered_load: float = 0.72
    seed: int = 79640


def _simulate(config: BenchmarkConfig, safe: bool) -> dict[str, Any]:
    rng = random.Random(config.seed)
    jitter = [rng.uniform(0.0, config.jitter_us) for _ in range(config.operations)]
    fault_rng = random.Random(config.seed + 17)
    cancellation_fault = [
        fault_rng.random() < config.cancel_fraction for _ in range(config.operations)
    ]

    # Each worker receives a deterministic round-robin share of the arrival
    # stream.  The aggregate arrival rate is offered_load times the baseline
    # aggregate service capacity, so the model remains in a stable queueing
    # regime rather than accumulating an artificial unbounded backlog.
    arrival_interval_us = config.base_service_us / (
        config.workers * config.offered_load
    )
    worker_finish_us = [0.0] * config.workers
    latencies_us: list[float] = []
    cancellation_events = 0

    for index in range(config.operations):
        worker = index % config.workers
        arrival_us = index * arrival_interval_us
        service_us = config.base_service_us + jitter[index]
        if safe:
            service_us += config.safety_validation_us
            service_us += config.lock_contention_us * (1.0 + 0.08 * (index % 5))
            if cancellation_fault[index]:
                service_us += config.cancel_reconcile_us
                cancellation_events += 1

        start_us = max(arrival_us, worker_finish_us[worker])
        finish_us = start_us + service_us
        worker_finish_us[worker] = finish_us
        latencies_us.append(finish_us - arrival_us)

    makespan_us = max(worker_finish_us)
    makespan_s = makespan_us / 1_000_000.0
    p50 = percentile(latencies_us, 50)
    p95 = percentile(latencies_us, 95)
    p99 = percentile(latencies_us, 99)
    return {
        "operations": config.operations,
        "workers": config.workers,
        "makespan_us": makespan_us,
        "throughput_ops_per_s": config.operations / makespan_s,
        "latency_p50_us": p50,
        "latency_p95_us": p95,
        "latency_p99_us": p99,
        "latency_max_us": max(latencies_us),
        "cancellation_fault_events": cancellation_events if safe else 0,
        "model": "deterministic paired queue model with fixed simulated I/O service step",
    }


def evaluate_slo(config: BenchmarkConfig | None = None) -> dict[str, Any]:
    config = config or BenchmarkConfig()
    baseline = _simulate(config, safe=False)
    safe = _simulate(config, safe=True)
    throughput_ratio = safe["throughput_ops_per_s"] / baseline["throughput_ops_per_s"]
    p99_ratio = safe["latency_p99_us"] / baseline["latency_p99_us"]
    throughput_ok = throughput_ratio >= 0.75
    p99_ok = p99_ratio <= 1.15
    return {
        "config": asdict(config),
        "baseline": baseline,
        "safe": safe,
        "ratios": {
            "throughput_safe_over_baseline": throughput_ratio,
            "p99_safe_over_baseline": p99_ratio,
            "throughput_budget": 0.75,
            "p99_increase_budget": 1.15,
        },
        "gates": {
            "throughput_at_least_75_percent": throughput_ok,
            "p99_increase_at_most_15_percent": p99_ok,
        },
        "passed": throughput_ok and p99_ok,
        "notes": [
            "The model uses the same request/jitter/fault stream for both planes.",
            "It is a regression gate for protocol overhead and fault-window cost;",
            "production validation should replace the fixed service step with measured I/O.",
        ],
    }


def quick_slo() -> dict[str, Any]:
    return evaluate_slo(
        BenchmarkConfig(operations=1024, workers=8, seed=79640)
    )
