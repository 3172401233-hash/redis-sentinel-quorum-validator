#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q redis_sentinel_quorum_validator tests
python3 -m unittest discover -s tests -v
python3 run_validator.py acceptance
printf '\n--- acceptance summary ---\n'
cat artifacts/acceptance-summary.json
printf '\n--- memory pressure ---\n'
python3 run_validator.py pressure --output artifacts/memory-pressure-report.json
