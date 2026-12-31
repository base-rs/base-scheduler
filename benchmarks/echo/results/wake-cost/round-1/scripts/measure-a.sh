#!/bin/bash
# measure-a.sh (hold wake-2a, under hold.sh and nothp.py): wake-cost variants main (e6cc303 + counters), D, W, DW.
# 1. ping-pong perf stat, 5 rounds (perf2.sh); 2. syscall counts (sysc.so, diagnostic, untimed); 3. broadcast prototype,
# 4 workers on CPUs 0-3, 5 rounds; 4. echo (echo.py, the driver-wakes method), 5 rounds; 5. tl.py cost: hello at 1, 64
# and 1,000 connections and the WebSocket broadcast, at 1 and 4 workers, link layouts s1 and s2.
set -uo pipefail
cd "$(dirname "$0")"
ulimit -n 8192
R=results; mkdir -p $R/tmp
export TMPDIR=$PWD/$R/tmp BINS=$PWD/bins
echo "start $(date +%T)"
./perf2.sh $R/perf.txt 5
echo "perf done $(date +%T)"
for v in main D W DW; do
	for pairs in 1 8 64; do
		n=$((400000 / pairs)); [ $pairs = 1 ] && n=200000
		SYSC_OUT=$PWD/$R/sysc.txt SYSC_TAG="native-stealing@$v pairs=$pairs trips=$((pairs * n))" LD_PRELOAD=$PWD/sysc.so timeout 120 taskset -c 2,3 bins/pingpong-$v native-stealing $pairs $n >> $R/sysc-runs.txt
		SYSC_OUT=$PWD/$R/sysc.txt SYSC_TAG="native-exclusive@$v pairs=$pairs trips=$((pairs * n))" LD_PRELOAD=$PWD/sysc.so timeout 120 bins/pingpong-$v native-exclusive $pairs $n 2 3 >> $R/sysc-runs.txt
	done
done
echo "sysc done $(date +%T)"
for round in 1 2 3 4 5; do
	for run in $(for v in main D W DW; do for b in 1 16; do echo native-$v/$b; done; done | shuf) tokio-main/1 tokio-main/16; do
		c=${run%%-*}; rest=${run#*-}; v=${rest%/*}; b=${rest#*/}
		for size in 125 16384; do
			for m in 1024 2048; do
				line=$(BC_CASE=$c BC_BURST=$b BC_SIZE=$size BC_MESSAGES=$m BC_WORKERS=4 timeout 300 perf stat -x, -e instructions:u,instructions:k,context-switches -o $R/tmp/bc.csv taskset -c 0-3 bins/broadcast-$v)
				echo "round=$round variant=$v messages=$m | $line | $(awk -F, '/^[0-9]/ {printf "%s=%s ", $3, $1}' $R/tmp/bc.csv)" >> $R/broadcast.txt
			done
		done
	done
done
echo "broadcast done $(date +%T)"
python3 -I echo.py 5 $R/echo.jsonl
echo "echo done $(date +%T)"
python3 -I tl.py --part cost --only hello-1,hello-64,hello-1000,bc-1024,four-hello-1,four-hello-64,four-hello-1000,four-bc-1024 --round 1 --seeds 1,2 --variants main,D,W,DW
echo "done $(date +%T)"
