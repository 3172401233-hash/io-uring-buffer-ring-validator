#!/usr/bin/env python3
"""Root acceptance entry point used by run_checks.sh."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from io_uring_buffer_ring_validator.acceptance import run_acceptance  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    quick = "--quick" in args
    report = run_acceptance(quick=quick)
    if report["ok"]:
        print("ACCEPTANCE PASS")
        return 0
    print("ACCEPTANCE FAIL")
    for name, passed in report["gates"].items():
        if not passed:
            print(f"failed gate: {name}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
