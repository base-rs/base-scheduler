// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{Block, COUNT_LIMIT};

pub(super) fn abort() -> ! {
    panic!("block count limit");
}

#[test]
fn a_block_s_count_is_bounded() {
    let block = Block::allocate(1);
    let mut handles = Vec::new();
    for _ in 0..COUNT_LIMIT - 1 {
        handles.push(block.share());
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| block.share()));
    assert!(result.is_err());
    // The refused share counted itself; take it back so the block is freed.
    block
        .header()
        .count
        .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
}
