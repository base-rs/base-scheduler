#!/bin/bash
# run-depth1.sh: as run.sh, with the hot connections' count and depth per line ("name build mode scenario hot depth envs").
# run.sh: the rebalancing matrix on aiko. Server on CPUs 4-7 (4 workers), skew-load on 8-15,24-31 (8 threads).
# Each run: 1000 light WebSockets (one 64-byte message per 100 ms) and 4 hot ones (64 in flight), for SECONDS,
# with perf stat on the server over the measured part. Writes one JSON line per run to results.jsonl.
# Usage: run.sh [SECONDS] [LIST], LIST = lines "name mode scenario env..." (default: the matrix below).
set -euo pipefail
cd "$(dirname "$0")"
SECONDS_RUN=${1:-180}
R=$HOME/.cache/base-rs-agents/sched/rebalance
PROTO=$R/target-ws/release
QUERY=$R/target-ws-query/release
mkdir -p out
ulimit -n 8192
declare -A AT=([spread]=0,1,2,3 [pair]=0,1,4,5 [all4]=0,4,8,12 [all16]=$(seq -s, 0 4 60) [spread16]=$(seq -s, 0 15) [all64]=$(seq -s, 0 4 252))
matrix() {
	for scenario in all4 pair spread; do
		echo "B-$scenario proto base-scoped $scenario"
		echo "P-$scenario proto base-scoped $scenario CT_EXCLUSIVE=1"
		echo "PR10-$scenario proto base-scoped $scenario CT_EXCLUSIVE=1 NATIVE_REBALANCE_MS=10 NATIVE_REBALANCE_LOG=1"
		echo "PR100-$scenario proto base-scoped $scenario CT_EXCLUSIVE=1 NATIVE_REBALANCE_MS=100 NATIVE_REBALANCE_LOG=1"
		echo "AxN-$scenario proto base-multi $scenario CT_EXCLUSIVE=1"
	done
}
list=${2:-$(matrix)}
while read -r name build mode scenario hot depth envs; do
	[ -n "$name" ] || continue
	bin=$PROTO; [ "$build" = query ] && bin=$QUERY
	echo "run $name $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"
	rm -f out/$name.addr
	# shellcheck disable=SC2086
	env $envs CT_WORKERS=4 timeout $((SECONDS_RUN + 60)) taskset -c 4-7 $bin/echo-server $mode 127.0.0.1:0 > out/$name.addr 2> out/$name.err &
	server=$!
	for _ in $(seq 50); do [ -s out/$name.addr ] && break; sleep 0.1; done
	address=$(head -1 out/$name.addr)
	# timeout runs the server as its child.
	subject=$(pgrep -P $server | head -1)
	SKEW_HOT_AT=${AT[$scenario]} timeout $((SECONDS_RUN + 120)) taskset -c 8-15,24-31 $PROTO/skew-load "$address" 1000 "$hot" "$SECONDS_RUN" 8 100 "$depth" 64 > out/$name.load 2> out/$name.load.err &
	load=$!
	until grep -q measuring out/$name.load.err 2>/dev/null; do
		kill -0 $load 2>/dev/null || break
		sleep 0.2
	done
	# The server's counters over the measured part, less its last two seconds.
	timeout $((SECONDS_RUN + 30)) perf stat -x, -e instructions:u,cycles:u,instructions:k,context-switches,cpu-migrations -p $subject -o out/$name.perf -- sleep $((SECONDS_RUN - 2)) || true
	wait $load || echo "load exit $? for $name"
	kill $server 2>/dev/null || true
	wait $server 2>/dev/null || true
	python3 -I - "$name" "$build" "$mode" "$scenario" "$envs" "$hot" "$depth" <<'EOF' >> results-depth1.jsonl
import json, sys
name, build, mode, scenario, envs = sys.argv[1:6]
hot, depth = int(sys.argv[6]), int(sys.argv[7])
seconds = [json.loads(l) for l in open(f'out/{name}.load') if l.startswith('{"t"')]
summary = [json.loads(l)['summary'] for l in open(f'out/{name}.load') if l.startswith('{"summary"')]
perf = {}
for l in open(f'out/{name}.perf'):
    f = l.strip().split(',')
    if len(f) > 3 and f[0] and f[0][0].isdigit():
        perf[f[2]] = float(f[0])
rebalance = [l.strip() for l in open(f'out/{name}.err') if l.startswith('REBALANCE')]
print(json.dumps({'name': name, 'build': build, 'mode': mode, 'scenario': scenario, 'env': envs, 'hot': hot, 'depth': depth,
                  'seconds': seconds, 'summary': summary[0] if summary else None, 'perf': perf,
                  'rebalance': rebalance}))
EOF
done <<< "$list"
echo "done $(date +%T)"
