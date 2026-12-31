#!/bin/bash
# verify.sh OUT: on aiko, system calls (sysc.so, diagnostic) of the wake-3 binaries, so that each is shown to carry its
# variant: W′ about no eventfd writes in the 1-pair ping-pong; W′+D′ also few zero-timeout polls; D′'s pre-park turn
# shows as zero-timeout polls with Exclusive at 8 pairs. Plus hello (4 workers, 1 connection) per link layout.
set -uo pipefail
C=${WORK:?the working directory}; B=$C/wk/bins; S=$C/wake/sysc/sysc.so; OUT=$1
: > $OUT
for v in main Wp WpDp; do
	SYSC_OUT=$OUT SYSC_TAG="pingpong@$v stealing 1x400000" LD_PRELOAD=$S timeout 60 taskset -c 4,5 $B/pingpong-$v native-stealing 1 400000 > /dev/null
	SYSC_OUT=$OUT SYSC_TAG="pingpong@$v exclusive 8x50000" LD_PRELOAD=$S timeout 60 $B/pingpong-$v native-exclusive 8 50000 4 5 > /dev/null
	SYSC_OUT=$OUT SYSC_TAG="broadcast@$v native b16 125B" LD_PRELOAD=$S BC_CASE=native BC_BURST=16 BC_SIZE=125 BC_MESSAGES=1024 BC_WORKERS=4 timeout 120 taskset -c 8-11 $B/broadcast-$v > /dev/null
	addr=$(mktemp -p $C/tmp)
	SYSC_OUT=$OUT SYSC_TAG="echo@$v native-poll 4w 32c" LD_PRELOAD=$S timeout 60 taskset -c 4-7 $B/echo-$v server native-poll 4 32 > $addr &
	server=$!
	for i in $(seq 100); do [ -s $addr ] && break; sleep 0.05; done
	timeout 30 taskset -c 8-11 $B/echo-main client "$(head -1 $addr)" 32 1 64 1 2 > /dev/null
	wait $server
	rm -f $addr
done
for v in main-s3 main-s4 Wp-s1 Wp-s2 Wp-s3 Wp-s4 WpDp-s1 WpDp-s2 WpDp-s3 WpDp-s4; do
	: > $C/tmp/hello-$v.out
	SYSC_OUT=$OUT SYSC_TAG="hello@$v 4w 64c" LD_PRELOAD=$S CT_WORKERS=4 timeout 60 taskset -c 4-7 $B/$v-hello base-native-spawned > $C/tmp/hello-$v.out 2>/dev/null &
	server=$!
	for i in $(seq 100); do grep -q READY $C/tmp/hello-$v.out && break; sleep 0.05; done
	address=$(grep -m1 READY $C/tmp/hello-$v.out | sed 's/^READY //')
	timeout 30 taskset -c 8-11 h2load --h1 -c 64 -t 4 -D 2 http://$address/ > $C/tmp/h2load-$v.out 2>&1 || echo "h2load $v failed: $(tail -2 $C/tmp/h2load-$v.out)"
	kill -INT $server 2>/dev/null; sleep 0.5; kill $server 2>/dev/null; wait $server 2>/dev/null
	grep "^requests:" $C/tmp/h2load-$v.out | sed "s/^/hello@$v /"
	rm -f $C/tmp/hello-$v.out $C/tmp/h2load-$v.out
done
cat $OUT
