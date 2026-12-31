#!/bin/bash
# build.sh: the wake-cost variants' binaries for hana hold wake-2, into sched/wk/bins.
#   VARIANT-sSEED-{hello,echo-server,echo-load,h2_sink}: base-http (the trade-offs copy, with the counters reporter,
#     CT_SLEEPER and CT_SPIN_US) against sched/wk/VARIANT, linked by lld with sections shuffled by SEED (tl.py's cases).
#   echo-VARIANT: base-scheduler's echo benchmark from the variant's own tree (the driver-wakes record's echo).
#   broadcast-VARIANT, pingpong-VARIANT: the cross-worker agent's prototype (unchanged copy) and the ping-pong.
# One target directory per crate, shared by the variants. Every step has a deadline.
set -uo pipefail
C=${WORK:?the working directory}
H=$C/tradeoffs/http
W=$C/wk
OUT=$W/bins
export PATH=$HOME/.cargo/bin:$PATH RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= TMPDIR=$C/tmp
CPUS=16-23
mkdir -p $OUT
fail() { echo "FAILED: $*"; exit 1; }
for v in ${VARIANTS:-main D W DW}; do
	tree=$W/$v
	[ -d $tree ] || fail "no tree $tree"
	for f in Cargo.toml benchmarks/hello/Cargo.toml benchmarks/websocket/Cargo.toml; do
		sed "s#TREE#$tree#g" $H/$f.in > $H/$f
	done
	for seed in ${SEEDS:-1 2}; do
		touch $H/benchmarks/hello/src/main.rs $H/benchmarks/websocket/src/echo_server.rs $H/benchmarks/websocket/src/echo_load.rs $H/crates/server/examples/h2_sink.rs
		common="SHUFFLE_SEED=$seed RUSTFLAGS=-Clinker=$C/lld-shuffle.sh TL_NONE=1"
		(cd $H/benchmarks/hello && env $common CARGO_TARGET_DIR=$W/t-hello timeout 1800 nice taskset -c $CPUS cargo build -q --release --offline) || fail "hello $v $seed"
		(cd $H/benchmarks/websocket && env $common CARGO_TARGET_DIR=$W/t-ws timeout 1800 nice taskset -c $CPUS cargo build -q --release --offline --bin echo-server --bin echo-load) || fail "ws $v $seed"
		(cd $H && env $common CARGO_TARGET_DIR=$W/t-root timeout 1800 nice taskset -c $CPUS cargo build -q --release --offline -p base-http-server --features http2 --example h2_sink) || fail "h2 $v $seed"
		cp $W/t-hello/release/base-http-hello-benchmark $OUT/$v-s$seed-hello
		cp $W/t-ws/release/echo-server $OUT/$v-s$seed-echo-server
		cp $W/t-ws/release/echo-load $OUT/$v-s$seed-echo-load
		cp $W/t-root/release/examples/h2_sink $OUT/$v-s$seed-h2_sink
		echo "$(date +%T) $v s$seed $(sha256sum < $OUT/$v-s$seed-hello | cut -c1-10)"
	done
	(cd $tree && CARGO_TARGET_DIR=$W/t-echo timeout 1800 nice taskset -c $CPUS cargo build -q --release -p base-scheduler-benchmark-echo) || fail "echo $v"
	cp $W/t-echo/release/base-scheduler-benchmark-echo $OUT/echo-$v
	b=$W/bc-$v
	rm -rf $b
	cp -r $C/wake/broadcast-prototype $b
	sed -i "s#path = \"../base-scheduler\"#path = \"$tree\"#; s#path = \"../base-scheduler/crates/native\"#path = \"$tree/crates/native\"#" $b/Cargo.toml
	cmp -s $C/wake/broadcast-prototype/src/bin/broadcast.rs $b/src/bin/broadcast.rs || fail "broadcast source differs"
	(cd $b && CARGO_TARGET_DIR=$C/target-broadcast timeout 1800 nice taskset -c $CPUS cargo build -q --release --bin broadcast) || fail "broadcast $v"
	cp $C/target-broadcast/release/broadcast $OUT/broadcast-$v
	(cd $W/pp-$v && CARGO_TARGET_DIR=$C/target-wake timeout 1800 nice taskset -c $CPUS cargo build -q --release) || fail "pingpong $v"
	cp $C/target-wake/release/pingpong $OUT/pingpong-$v
	echo "$(date +%T) $v echo/broadcast/pingpong done"
done
(cd $OUT && sha256sum * > ../bins.sha256)
echo "all built $(date +%T)"
