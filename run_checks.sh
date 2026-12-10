#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "== compile =="
python3 -m compileall -q io_uring_buffer_ring_validator

echo "== unit tests =="
python3 -m unittest discover -s tests -p 'test_*.py' -v

echo "== acceptance =="
python3 -m io_uring_buffer_ring_validator acceptance \
  --output artifacts/io-uring-buffer-ring-report.json \
  --summary artifacts/acceptance-summary.json \
  --trace artifacts/trace.jsonl
