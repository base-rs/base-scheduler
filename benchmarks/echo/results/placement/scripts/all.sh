#!/bin/bash
# all.sh: the matrix (180 s runs), then the cost runs (60 s, 3 rounds) into results-cost.jsonl.
set -euo pipefail
cd "$(dirname "$0")"
timeout 4000 ./run.sh 180
mv results.jsonl results-matrix.jsonl
cost=""
for round in 1 2 3; do
	cost+="Q-$round query base-scoped spread
B0-$round proto base-scoped spread
PQ-$round query base-scoped spread CT_EXCLUSIVE=1
P0-$round proto base-scoped spread CT_EXCLUSIVE=1
PF10-$round proto base-scoped spread CT_EXCLUSIVE=1 NATIVE_REBALANCE_MS=10 NATIVE_REBALANCE_FORCE=1 NATIVE_REBALANCE_LOG=1
PF1-$round proto base-scoped spread CT_EXCLUSIVE=1 NATIVE_REBALANCE_MS=1 NATIVE_REBALANCE_FORCE=1 NATIVE_REBALANCE_LOG=1
"
done
timeout 2000 ./run.sh 60 "$cost"
mv results.jsonl results-cost.jsonl
echo "all done $(date +%T)"
