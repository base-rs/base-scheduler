// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::io;

/// Bounded provided-buffer storage for a concrete io_uring multishot receive.
///
/// The ring may receive ahead. Held messages consume the configured buffers; returning a lease makes its storage available again.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecvMsgMultishotOptions {
    /// Number of reusable payload buffers, in 1..=32768.
    pub buffer_count: u16,
    /// Nonzero payload capacity per message. Receive metadata is additional.
    pub buffer_size: usize,
}

impl Default for RecvMsgMultishotOptions {
    fn default() -> Self {
        Self {
            buffer_count: 8,
            buffer_size: 65536,
        }
    }
}

impl RecvMsgMultishotOptions {
    /// Validate provided-buffer count and payload size limits.
    pub fn validate(self) -> io::Result<()> {
        if self.buffer_count == 0
            || self.buffer_count > 32768
            || self.buffer_size == 0
            || self.buffer_size.saturating_mul(self.buffer_count as usize) > isize::MAX as usize
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "multishot requires 1..=32768 nonempty buffers with total payload storage fitting isize",
            ));
        }
        Ok(())
    }
}
