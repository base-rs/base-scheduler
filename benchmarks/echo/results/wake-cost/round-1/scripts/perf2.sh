#!/bin/bash
# perf2.sh OUT ROUNDS: per round trip, perf stat counts of the ping-pong at N and 2N round trips per pair, for each
# variant's native-stealing and native-exclusive and main's tokio-multi-io and tokio-current-io controls; 1, 8 and 64
# pairs; rounds interleaved, variants in a shuffled order per round. CPUs 2 and 3 (separate cores).
set -uo pipefail
OUT=$1; ROUNDS=${2:-5}; A=2; B=3
: > "$OUT"
one() { # bin subject pairs rounds
	local tmp; tmp=$(mktemp -p "${TMPDIR:-/tmp}") bin=$1; shift
	case $1 in native-exclusive|tokio-current|tokio-current-io) set -- "$1" "$2" "$3" "$A" "$B"; pre="";; *) pre="taskset -c $A,$B";; esac
	line=$(timeout 300 perf stat -x, -e instructions:u,instructions:k,cycles:u,cycles:k,context-switches -o "$tmp" $pre "$bin" "$@")
	echo "$line ; $(awk -F, '/^[0-9]/ {printf "%s=%s ", $3, $1}' "$tmp")"; rm -f "$tmp"
}
for round in $(seq "$ROUNDS"); do
	for pairs in 1 8 64; do
		n=$((400000 / pairs)); [ "$pairs" = 1 ] && n=200000
		for run in $(printf '%s\n' main:native-stealing D:native-stealing W:native-stealing DW:native-stealing main:native-exclusive D:native-exclusive W:native-exclusive DW:native-exclusive main:tokio-multi-io main:tokio-current-io | shuf); do
			v=${run%%:*} subject=${run#*:}
			a=$(one bins/pingpong-$v $subject $pairs $n); b=$(one bins/pingpong-$v $subject $pairs $((2 * n)))
			echo "round=$round subject=$subject@$v pairs=$pairs n=$n | A $a | B $b" >> "$OUT"
		done
	done
done
