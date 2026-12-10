"""Command-line entry point for the validator."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Optional, Sequence

from .acceptance import run_acceptance
from .benchmark import evaluate_slo, quick_slo
from .naive import run_naive_control
from .scenario import run_canonical_campaign


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m io_uring_buffer_ring_validator",
        description="Validate io_uring buffer-ring cancellation and reuse invariants.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run all gates and write reports")
    acceptance.add_argument("--quick", action="store_true", help="smaller thread/SLO campaign")
    acceptance.add_argument("--output", default="artifacts/io-uring-buffer-ring-report.json")
    acceptance.add_argument("--summary", default="artifacts/acceptance-summary.json")
    acceptance.add_argument("--trace", default="artifacts/trace.jsonl")

    campaign = subparsers.add_parser("campaign", help="run the canonical chaos timeline")
    campaign.add_argument("--trace", default="artifacts/trace.jsonl")

    benchmark = subparsers.add_parser("benchmark", help="print paired SLO metrics")
    benchmark.add_argument("--quick", action="store_true")

    naive = subparsers.add_parser("naive-control", help="run the unsafe negative control")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(
            output_path=args.output,
            summary_path=args.summary,
            trace_path=args.trace,
            quick=args.quick,
        )
        print("== io_uring buffer-ring acceptance ==")
        for name, passed in report["gates"].items():
            print(f"[{'PASS' if passed else 'FAIL'}] {name}")
        metrics = report["key_metrics"]
        print(
            f"throughput_ratio={metrics['throughput_ratio']:.4f} "
            f"(>=0.75), p99_ratio={metrics['p99_ratio']:.4f} (<=1.15)"
        )
        print(f"report={args.output}")
        print(f"summary={args.summary}")
        return 0 if report["ok"] else 1

    if args.command == "campaign":
        result = run_canonical_campaign(args.trace)
        print(json.dumps({"ok": result["ok"], "checks": len(result["checks"]), "evidence": result["evidence"]}, ensure_ascii=False, indent=2))
        return 0 if result["ok"] else 1

    if args.command == "benchmark":
        result = quick_slo() if args.quick else evaluate_slo()
        print(json.dumps(result["ratios"], indent=2))
        return 0 if result["passed"] else 1

    if args.command == "naive-control":
        result = run_naive_control()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["control_reproduction_ok"] else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
