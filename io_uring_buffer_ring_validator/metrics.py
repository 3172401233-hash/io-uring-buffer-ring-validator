"""Small latency/throughput statistics used by the SLO gates."""

from __future__ import annotations

import math
from statistics import mean
from typing import Sequence


def percentile(samples: Sequence[float], percent: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (percent / 100.0) * (len(ordered) - 1)
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return float(ordered[lower])
    weight = rank - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def latency_summary(samples_ns: Sequence[int]) -> dict[str, float]:
    samples = [float(value) for value in samples_ns]
    if not samples:
        return {
            "count": 0,
            "mean_us": 0.0,
            "p50_us": 0.0,
            "p95_us": 0.0,
            "p99_us": 0.0,
            "max_us": 0.0,
        }
    return {
        "count": len(samples),
        "mean_us": mean(samples) / 1000.0,
        "p50_us": percentile(samples, 50) / 1000.0,
        "p95_us": percentile(samples, 95) / 1000.0,
        "p99_us": percentile(samples, 99) / 1000.0,
        "max_us": max(samples) / 1000.0,
    }


def throughput_ops_per_second(operations: int, elapsed_seconds: float) -> float:
    if elapsed_seconds <= 0:
        raise ValueError("elapsed time must be positive")
    return operations / elapsed_seconds


def ratio(numerator: float, denominator: float) -> float:
    if denominator == 0:
        return 0.0 if numerator == 0 else math.inf
    return numerator / denominator
