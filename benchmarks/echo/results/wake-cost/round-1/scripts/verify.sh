#!/bin/bash
# verify.sh OUT: on aiko, each variant's binaries' system calls under sysc.so (diagnostic), so that each binary is shown
# to carry its variant: W makes about no eventfd writes at low concurrency, D few zero-timeout epoll polls.
set -uo pipefail
C=${WORK:?the working directory}; B=$C/wk/bins; S=$C/wake/sysc/sysc.so; OUT=$1
: > $OUT
for v in main D W DW; do
	SYSC_OUT=$OUT SYSC_TAG="pingpong@$v 1x400000" LD_PRELOAD=$S timeout 60 taskset -c 4,5 $B/pingpong-$v native-stealing 1 400000 > /dev/null
	# echo: native-poll, 4 workers, 1 connection, 2 s, main's client.
	addr=$(mktemp -p $C/tmp)
	SYSC_OUT=$OUT SYSC_TAG="echo@$v native-poll 4w 1c" LD_PRELOAD=$S timeout 60 taskset -c 4-7 $B/echo-$v server native-poll 4 1 > $addr &
	server=$!
	for i in $(seq 100); do [ -s $addr ] && break; sleep 0.05; done
	timeout 30 taskset -c 8-11 $B/echo-main client "$(head -1 $addr)" 1 1 64 1 2 > /dev/null
	wait $server
	rm -f $addr
	# hello: base-native-spawned, 4 workers, h2load 1 connection for 2 s.
	: > $C/tmp/hello-$v.out
	SYSC_OUT=$OUT SYSC_TAG="hello@$v 4w 1c" LD_PRELOAD=$S CT_WORKERS=4 TL_COUNTERS_FILE=$C/tmp/hello-$v.counters timeout 60 taskset -c 4-7 $B/$v-s1-hello base-native-spawned > $C/tmp/hello-$v.out 2>/dev/null &
	server=$!
	for i in $(seq 100); do grep -q READY $C/tmp/hello-$v.out && break; sleep 0.05; done
	address=$(grep -m1 READY $C/tmp/hello-$v.out | sed 's/^READY //')
	timeout 30 taskset -c 8-11 h2load --h1 -c 1 -D 2 http://$address/ > $C/tmp/h2load-$v.out 2>&1 || echo "h2load $v failed: $(tail -2 $C/tmp/h2load-$v.out)"
	kill -INT $server 2>/dev/null; sleep 0.5; kill $server 2>/dev/null; wait $server 2>/dev/null
	grep "^requests:" $C/tmp/h2load-$v.out | sed "s/^/hello@$v /"
	SYSC_OUT=$OUT SYSC_TAG="broadcast@$v native b1 16KiB" LD_PRELOAD=$S BC_CASE=native BC_BURST=1 BC_SIZE=16384 BC_MESSAGES=512 BC_WORKERS=4 timeout 120 taskset -c 8-11 $B/broadcast-$v > /dev/null
done
cat $OUT
