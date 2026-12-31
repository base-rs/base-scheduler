#!/bin/bash
# measure-b.sh (hold wake-2b, under hold.sh and nothp.py): tl.py late (late-1, late-4: saturated, timer lateness of a
# 1 ms sleeper; long-1, long-4: a 50 us handler) and fair (one light connection beside 1,000 busy ones, 1 and 4 workers),
# for main, D, W and DW, link layouts s1 and s2.
set -uo pipefail
cd "$(dirname "$0")"
ulimit -n 8192
mkdir -p results/tmp
export TMPDIR=$PWD/results/tmp BINS=$PWD/bins
echo "start $(date +%T)"
python3 -I tl.py --part late --only late-1,late-4,long-1,long-4 --round 1 --seeds 1,2 --variants main,D,W,DW
echo "late done $(date +%T)"
python3 -I tl.py --part fair --only fair-1,fair-4 --round 2 --seeds 1,2 --variants main,D,W,DW
echo "done $(date +%T)"
