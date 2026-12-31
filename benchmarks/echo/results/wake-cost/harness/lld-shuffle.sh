#!/bin/sh
# A linker for rustc: lld with its input sections shuffled by SHUFFLE_SEED, so that each link gets a different code layout.
exec cc -fuse-ld=lld -Wl,--shuffle-sections="*=${SHUFFLE_SEED:?}" "$@"
