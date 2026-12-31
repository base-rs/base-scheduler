#!/bin/bash
# build.sh (hold wake-3): binaries for W′ (scratch/wake-Wp) and W′+D′ (scratch/wake-WpDp), and main's extra link
# layouts, into sched/wk/bins.
#   VARIANT-sSEED-{hello,echo-server,echo-load}: base-http (the trade-offs copy) against sched/wk/VARIANT, linked by lld
#     with sections shuffled by SEED (tl.py's cases). Wp and WpDp: seeds 1-4; main: seeds 3 and 4 (1 and 2 from wake-2).
#   echo-VARIANT, broadcast-VARIANT, pingpong-VARIANT: each in the variant's own target directory (wk/t-VARIANT-small),
#     since cargo hashes a workspace member by its path inside the workspace, so a shared target gives stale binaries.
set -uo pipefail
C=${WORK:?the working directory}
H=$C/tradeoffs/http
W=$C/wk
OUT=$W/bins
export PATH=$HOME/.cargo/bin:$PATH RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= TMPDIR=$C/tmp
CPUS=16-23
fail() { echo "FAILED: $*"; exit 1; }
http() { # variant seed
	local v=$1 seed=$2 tree=$W/$1
	for f in Cargo.toml benchmarks/hello/Cargo.toml benchmarks/websocket/Cargo.toml; do
		sed "s#TREE#$tree#g" $H/$f.in > $H/$f
	done
	touch $H/benchmarks/hello/src/main.rs $H/benchmarks/websocket/src/echo_server.rs $H/benchmarks/websocket/src/echo_load.rs
	common="SHUFFLE_SEED=$seed RUSTFLAGS=-Clinker=$C/lld-shuffle.sh TL_NONE=1"
	(cd $H/benchmarks/hello && env $common CARGO_TARGET_DIR=$W/t-hello timeout 1800 nice taskset -c $CPUS cargo build -q --release --offline) || fail "hello $v $seed"
	(cd $H/benchmarks/websocket && env $common CARGO_TARGET_DIR=$W/t-ws timeout 1800 nice taskset -c $CPUS cargo build -q --release --offline --bin echo-server --bin echo-load) || fail "ws $v $seed"
	cp $W/t-hello/release/base-http-hello-benchmark $OUT/$v-s$seed-hello
	cp $W/t-ws/release/echo-server $OUT/$v-s$seed-echo-server
	cp $W/t-ws/release/echo-load $OUT/$v-s$seed-echo-load
	echo "$(date +%T) $v s$seed $(sha256sum < $OUT/$v-s$seed-hello | cut -c1-10)"
}
for seed in 3 4; do http main $seed; done
for v in Wp WpDp; do
	tree=$W/$v
	[ -d $tree ] || fail "no tree $tree"
	for seed in 1 2 3 4; do http $v $seed; done
	T=$W/t-$v-small
	(cd $tree && CARGO_TARGET_DIR=$T timeout 1800 nice taskset -c $CPUS cargo build -q --release -p base-scheduler-benchmark-echo) || fail "echo $v"
	cp $T/release/base-scheduler-benchmark-echo $OUT/echo-$v
	b=$W/bc-$v
	rm -rf $b
	cp -r $C/wake/broadcast-prototype $b
	sed -i "s#path = \"../base-scheduler\"#path = \"$tree\"#; s#path = \"../base-scheduler/crates/native\"#path = \"$tree/crates/native\"#" $b/Cargo.toml
	cmp -s $C/wake/broadcast-prototype/src/bin/broadcast.rs $b/src/bin/broadcast.rs || fail "broadcast source differs"
	(cd $b && CARGO_TARGET_DIR=$T timeout 1800 nice taskset -c $CPUS cargo build -q --release --bin broadcast) || fail "broadcast $v"
	cp $T/release/broadcast $OUT/broadcast-$v
	p=$W/pp-$v
	rm -rf $p
	mkdir -p $p
	cp -r $W/pp-main/Cargo.toml $W/pp-main/Cargo.lock $W/pp-main/src $p/
	sed -i "s#sched/wk/main\"#sched/wk/$v\"#; s#sched/wk/main/crates/native\"#sched/wk/$v/crates/native\"#" $p/Cargo.toml
	grep -q "wk/$v/crates/native" $p/Cargo.toml || fail "pingpong manifest $v"
	(cd $p && CARGO_TARGET_DIR=$T timeout 1800 nice taskset -c $CPUS cargo build -q --release) || fail "pingpong $v"
	cp $T/release/pingpong $OUT/pingpong-$v
	echo "$(date +%T) $v echo/broadcast/pingpong done"
done
echo "all built $(date +%T)"
