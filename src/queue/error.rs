// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::fmt;

/// Why [`QueueSender::try_send`](crate::QueueSender::try_send) did not queue its value, which it returns.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum QueueTrySendError<T> {
    /// The queue holds as many values as its length limit allows.
    Full(T),
    /// The receiver is gone.
    Closed(T),
}

/// Why [`QueueSender::send`](crate::QueueSender::send) did not queue its value, which it returns.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum QueueSendError<T> {
    /// The receiver is gone.
    Closed(T),
    /// The send's cancellation was requested before it found room.
    Cancelled(T),
}

impl<T> QueueTrySendError<T> {
    /// The value that was not queued.
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(value) | Self::Closed(value) => value,
        }
    }
}

impl<T> QueueSendError<T> {
    /// The value that was not queued.
    pub fn into_inner(self) -> T {
        match self {
            Self::Closed(value) | Self::Cancelled(value) => value,
        }
    }
}

// The value is left out, so that any value can be reported.
impl<T> fmt::Debug for QueueTrySendError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Full(_) => "Full(..)",
            Self::Closed(_) => "Closed(..)",
        })
    }
}

impl<T> fmt::Debug for QueueSendError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Closed(_) => "Closed(..)",
            Self::Cancelled(_) => "Cancelled(..)",
        })
    }
}

impl<T> fmt::Display for QueueTrySendError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Full(_) => "queue is full",
            Self::Closed(_) => "queue's receiver is gone",
        })
    }
}

impl<T> fmt::Display for QueueSendError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Closed(_) => "queue's receiver is gone",
            Self::Cancelled(_) => "operation cancelled",
        })
    }
}

impl<T> std::error::Error for QueueTrySendError<T> {}

impl<T> std::error::Error for QueueSendError<T> {}
